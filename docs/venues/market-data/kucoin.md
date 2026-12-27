# KuCoin Market Data

Live-only incremental UTA OBU level-book and trade feed for KuCoin spot and USDT-/USDC-settled linear perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`KUCOIN.BTCUSDT`) and USDT-/USDC-settled linear perpetuals (`KUCOIN.BTCUSDTP`, `KUCOIN.BTCUSDCP`) |
| **Book** | Multi-depth merged UTA OBU book: real-time `obu` `depth: "1"` (BBO snapshot) arbitrated over `increment@10ms` (500 levels/side at 10 ms cadence, `O`/`C`-sequenced, `rpiFilter: 0`) by shared `C`, plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Spot leads; futures mixed & inside non-RPI touch** — local trade book-cleaning is **off**. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): futures trades are flagged and leave the book alone, and the recorded book leaves RPI orders out. Spot trades carry no flag, so whether spot has them is unknown |
| **Per-event updates** | **No** for full book (UTA `obu` `depth: "1"` is near real-time for non-RPI BBO changes only, while `increment@10ms` conflates deeper non-RPI deltas over 10 ms windows and `MergedBook` suppresses no-op catch-ups); **Yes** for trades (`trade` pushes one fill per message in real time, including futures `rpi: true` fills omitted from the `rpiFilter: 0` book). |
| **Same-event correlation** | **Partial (book vs. book only)** — `depth: "1"` and `increment@10ms` share `d.C` in `sourceSequence` (new rows retain `d.O` in `firstUpdateId`, and `increment@10ms` batches `[O..C]`); **No** for trade vs. trade or trade vs. book (trade `sourceSequence = d.E` is a disjoint sequence space, with no order/match ID). |
| **Venue time ⇒ distinct event** | **No** — 10 ms `increment@10ms` diffs carry a single `d.M` (synthetic minute images use `receivedTimestampNs`, and `eventTimestampNs` is publish `P`), so a trade or `depth: "1"` BBO routinely has a different `d.M` than the `increment@10ms` diff reflecting it. |
| **Clock** | Replay on `receivedTimestampNs`; nanosecond matching-engine `d.M` in `timestampNs` and publish `P` in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#kucoin) (10 ms book lead on futures only) |
| **Units** | Spot in base units; **perpetuals in contracts** scaled via `instrument-metadata.json` (`unitSize`) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Perpetual sizes are contracts:** replay and live scale `KUCOIN.*P` sizes exclusively via `instrument-metadata.json` (`unitSize`). The recorder refuses to start if a perpetual's multiplier is missing or mismatched.
- **RPI fills print inside the recorded non-RPI touch on futures:** `rpiFilter: 0` excludes Retail Price Improvement orders from the book, yet ~45.3% of futures trades print inside the non-RPI BBO (and 7 of 314 sampled trades carried `rpi: true`). A flagged trade reaches trade signals in live trading and replay, but never changes passive-flow signals. In simulation it [fills only orders priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades) and clears the queue ahead of them. `SourceExchange::trades_lead_the_book` is off.
- **Legacy `XBT` symbol mapping:** KuCoin names Bitcoin perpetuals `XBTUSDTM` / `XBTUSDCM`; exact `baseCurrency == "XBT"` maps to `BTC` (`KUCOIN.BTCUSDTP`), while tokens like `AIXBT` keep their spelling (`KUCOIN.AIXBTUSDTP`).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot", "symbol": "BTC-USDT"}` for spot, or `{"category": "perp", "symbol": "XBTUSDTM"}` for linear perpetuals.
- **Instrument ID:**
  - **Spot:** base and quote joined without the hyphen (`KUCOIN.BTCUSDT`).
  - **Linear perpetual:** canonical base and quote plus `P`, mapping KuCoin's legacy `XBT` base currency spelling to `BTC` (`XBTUSDTM` → `KUCOIN.BTCUSDTP`, `XBTUSDCM` → `KUCOIN.BTCUSDCP`, `ETHUSDTM` → `KUCOIN.ETHUSDTP`). Only exact `baseCurrency == "XBT"` maps to `"BTC"`; tokens such as `AIXBT` keep their spelling (`KUCOIN.AIXBTUSDTP`). Defined in `crates/venues/src/kucoin.rs`.
- **Validation:** at startup (and on config refresh), the recorder resolves instruments from KuCoin's UTA REST endpoint (`GET /api/ua/v1/market/instrument?tradeType=SPOT|FUTURES`) and refuses unlisted symbols, inverse contracts (`isInverse: true`), dated delivery contracts (`contractType != "0"`), malformed pair names, or duplicate instrument names.
- **Units:** spot sizes are in base units and need no entry. Perpetual sizes are contracts: replay and live consumers scale them by the instrument's `instrument-metadata.json` multiplier (`unitSize` — e.g. on `KUCOIN.BTCUSDTP`, `1 contract × 0.001 = 0.001 BTC`), and by nothing else. The recorder refuses to start if a perpetual's `unitSize` is missing from or differs from `instrument-metadata.json`.
- **Market definitions:** each segment header carries `instrument`, `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`, `contract_value` (`unitSize` on perpetuals), `min_size`, and `min_notional` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoints & channels:** UTA (Unified Trading Account) WebSocket V2 Order Book Update (`obu` `depth: "increment@10ms"`, `rpiFilter: 0`), `obu` (`depth: "1"`, `rpiFilter: 0`), and `trade` on `wss://x-push-spot.kucoin.com` (`tradeType: "SPOT"`) and `wss://x-push-futures.kucoin.com` (`tradeType: "FUTURES"`). UTA public push endpoints require no connect token and deliver UTF-8 JSON payloads in WebSocket binary frames.
- **Multi-depth arbitration:** `obu` `depth: "1"` (real-time BBO snapshots, `O == C`) and `increment@10ms` (500 levels/side, 10 ms incremental) share one sequence space `C` (same-`C` BBOs agree 100% on both spot and futures). The recorder keeps both in a shared `MergedBook` (`crates/market_data/src/merged_book.rs`), letting `depth: "1"` update the touch in real time ahead of the 10 ms window while `increment@10ms` supplies deeper levels and identical catch-up diffs are suppressed.
- **OBU (`increment@10ms`):** sends an immediate 500-level-per-side in-band venue snapshot on subscribe (`t: "snapshot"`, `O == C`), followed by 10 ms-aggregated incremental updates (`t: "delta"`) carrying `O` (`sequenceStart`) and `C` (`sequenceEnd`). KuCoin sends zero-size updates for levels that empty or fall outside the top 500.
- **Minute book images:** the recorder archives the full merged book as a `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, so `replay::venue_time` returns `None`, and `eventTimestampNs` is `null`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Public trades (`trade.SPOT` / `trade.FUTURES`):** pushes one trade object per message in real time with explicit `"buy"` / `"sell"` aggressor side, price `p`, size `q` (base units on spot, contracts on futures), matching-engine time `M`, and trade ID `ti` (falling back to event sequence `E`).
- **Retail Price Improvement (RPI) fills:** RPI orders are retail-UI-only maker quotes that API orders cannot hit, so KuCoin's `rpiFilter: 0` book omits them — which is why RPI executions print inside the recorded non-RPI touch and would mislead a naive trade book-cleaner. Futures trades carry an `rpi` flag archived on the trade payload (`null` on spot, which does not send it). On 30 seconds of live `XBTUSDTM` and `ETHUSDTM` trades on 2026-12-07, 7 of 314 had `rpi: true`. The share varies widely: in 150 seconds across five futures markets on 2026-12-27, 194 of 286 did. Live trading and replay both read the flag and treat these as off-book trades (`PublicTradeUpdate::Rpi`). The recorder has archived the flag since its first version (2026-12-07). Recordings without it, such as [Tardis backfills](tardis.md#trades-and-book-alignment), replay every trade as an order-book trade.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree.
- **Spot trades lead; futures trades are mixed and print inside the non-RPI touch:** measured on 20 seconds of live data on 2026-12-07 on `BTC-USDT` (`n=158`) and `XBTUSDTM` (`n=203`):
  - **Spot:** `trade` arrives ~5 ms ahead of the 10 ms-aggregated `obu` update (0.0% of trades arrived with `book_M > trade_M`; `trade` p50 `rx - M` 66.28 ms vs `obu` 71.22 ms).
  - **Futures:** 9.9% (20/203) arrived after an `obu` update carrying a newer matching-engine timestamp (`book_M > trade_M`), and 45.3% (92/203) printed inside the `rpiFilter: 0` BBO touch.
- **No local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `false` so late-arriving or inside-touch futures trades do not erroneously consume resting non-RPI liquidity; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Nanosecond venue timestamps:** UTA pushes both the matching-engine timestamp (`d.M`, archived in `timestampNs` and exposed as `venue_timestamp_ns` during replay, and on live trades) and the outer publish timestamp (`P`, preserved in `eventTimestampNs`, `null` on synthetic minute book images) in Unix epoch nanoseconds.
- **Observed publish lag (`P - M` on live data, 2026-12-07):**
  - Spot `obu`: p50 7.01 ms / p99 17.30 ms
  - Spot `trade`: p50 1.86 ms / p99 3.76 ms
  - Futures `obu`: p50 4.18 ms / p99 24.07 ms
  - Futures `trade`: p50 1.84 ms / p99 20.59 ms
- **`supports_venue_time`:** `true`. About 9.9% of futures trades arrive after an `obu` book message carrying a newer `d.M`, so monotonic clamping pushes late trades forward to the book message before them, matching as on receive time. See [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **OBU sequence gaps:** on `O > prev_C + 1` in `increment@10ms`, the recorder invalidates the `increment@10ms` depth in the `MergedBook` (keeping any synced `depth: "1"` BBO live, or emitting an empty `Snapshot` marker if no depth remains synced) and sends `UNSUBSCRIBE` + `SUBSCRIBE` on `obu` `increment@10ms` to trigger a fresh `snapshot`. Three consecutive gaps on one market exit the recorder with an error.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because KuCoin writes a full venue snapshot on subscribe and a minute book image from its first recording.
- **Heartbeats, connection loss, & silence:** the recorder sends application-level pings (`{"id": "...", "type": "ping"}`) every 18 s (matching KuCoin's `welcome` `pingInterval: 18000`). Any WebSocket error, EOF, `Close` frame, or 60 s of silence loses the connection, and the recorder [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `Snapshot`, resubscribes every market, and re-seeds from the new snapshots, writing on into the open segments.
- **Disconnects & backfill:** KuCoin is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 10 ms for futures and 0 ms for spot. A resting order joins behind
displayed size. Trades at its price consume that estimate first. The model treats
unexplained reductions as cancels and estimates how much was ahead. A matching print
within the lead replaces that estimate to avoid counting the reduction twice.

Futures trades can follow depth updates. A trade flagged as RPI leaves
visible depth alone, because the recorded book never showed the order it filled. It
[fills only orders priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades)
and clears the queue ahead of them, since its taker would have met those first. In
recordings without the flag, RPI prints replay as ordinary trades.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `kucoin_recorder` (`crates/market_data/src/kucoin/`), run as one systemd unit per category (`monte-recorder-kucoin-spot` with `KUCOIN_CATEGORY=spot` and `monte-recorder-kucoin-perp` with `KUCOIN_CATEGORY=perp`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "kucoin-perp",
    "binary": "kucoin_recorder",
    "extra_env": {
      "KUCOIN_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "XBTUSDTM" },
      { "category": "perp", "symbol": "ETHUSDTM" }
    ]
  }
  ```

  For spot, use `"name": "kucoin-spot"`, `"KUCOIN_CATEGORY": "spot"`, and `"category": "spot"` entries (for example `{"category": "spot", "symbol": "BTC-USDT"}`). For manual/smoke-test runs, put the same `{"instruments": [...]}` object in a file and set `MARKET_DATA_RECORDED_INSTRUMENTS` to its path. Adding instruments hot-reloads within 60 s without a restart.

- **`instrument-metadata.json` (required for perpetuals):** every `KUCOIN.*P` instrument must have its `unitSize` registered in `crates/market_data/config/instrument-metadata.json` (spot markets need no entry):

  ```json
  "KUCOIN.BTCUSDTP": {
    "quantity_multiplier": 0.001
  }
  ```

  Verify all entries against KuCoin's live `/api/ua/v1/market/instrument?tradeType=FUTURES` `unitSize`:

  ```sh
  PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges kucoin
  ```

- **Strategy `feed_settings` (optional):** KuCoin books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "KUCOIN.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `KUCOIN_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `KUCOIN_OBU_DEPTH` | `increment@10ms` | UTA incremental OBU depth/cadence mode |
  | `KUCOIN_FAST_OBU_DEPTH` | `1` | Fast BBO snapshot depth arbitrated over `KUCOIN_OBU_DEPTH` (`"1"` or `"none"` to disable) |
  | `KUCOIN_SPOT_WS_URL` | `wss://x-push-spot.kucoin.com` | Optional spot WebSocket override (tests default to local fakes) |
  | `KUCOIN_PERP_WS_URL` | `wss://x-push-futures.kucoin.com` | Optional perp WebSocket override |
  | `KUCOIN_WS_URL` | *(none)* | Fallback WebSocket override for both categories |
  | `KUCOIN_REST_URL` | `https://api.kucoin.com` | Optional REST endpoint override |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/kucoin/<category>/events/<SYMBOL>/YYYY/MM/DD/<start>_<end>.avro
```

- Examples: `kucoin/spot/events/BTC-USDT/2026/12/07/...avro` and `kucoin/perp/events/XBTUSDTM/2026/12/07/...avro`.
- **Schema:** [kucoin_market_event.avsc](../../../crates/market_data/schemas/kucoin_market_event.avsc), replayed via `crates/market_data/src/replay/kucoin.rs` and the shared `level_archive` reader.

::: details Venue stream and transport benchmark (2026-12-07)
KuCoin offers both **UTA WebSocket V2** direct push endpoints (`obu` at `increment@10ms`, `depth=50`, `depth=1`) and **Classic WebSocket** endpoints (token-authenticated via `POST /api/v1/bullet-public`, offering `/market/level2`, `/spotMarket/level2Depth50`, `/contractMarket/level2`, and `/contractMarket/level2Depth50`). We benchmarked them side by side on live `BTC-USDT` spot and `XBTUSDTM` perpetual streams for 20 seconds each on 2026-12-07 from the same host:

| Category | Venue stream / transport | Rate (msg/s) | Avg size (B/msg) | `rx - M` p50 / p90 / p99 (ms) | `P - M` p50 / p99 (ms) |
| --- | --- | ---: | ---: | --- | --- |
| Spot | UTA `obu` (`increment@10ms`, 500 lvls) | 62.8 | 604 | 71.22 / 75.76 / 93.43 | 7.01 / 17.30 |
| Spot | UTA `obu` (`depth=50`, 100 ms) | 9.6 | 2566 | 69.60 / 77.99 / 102.27 | 4.09 / 37.00 |
| Spot | UTA `obu` (`depth=1`, BBO only) | 87.8 | 206 | 69.05 / 70.95 / 136.57 | 1.39 / 2.31 |
| Spot | UTA `trade` (real-time) | 8.3 | 178 | 66.28 / 68.37 / 69.98 | 1.86 / 3.76 |
| Spot | Classic `/market/level2` (unbatched) | 1050.8 | 268 | 65.99 / 67.27 / 179.60 | — |
| Spot | Classic `/spotMarket/level2Depth50` (100 ms) | 9.3 | 2543 | 72.83 / 81.25 / 105.45 | — |
| Perp | UTA `obu` (`increment@10ms`, 500 lvls) | 86.1 | 477 | 71.52 / 82.28 / 95.73 | 4.18 / 24.07 |
| Perp | UTA `obu` (`depth=50`, 100 ms) | 9.7 | 1826 | 75.73 / 83.51 / 94.09 | 11.23 / 29.43 |
| Perp | UTA `obu` (`depth=1`, BBO only) | 151.0 | 197 | 70.46 / 76.71 / 121.20 | 1.29 / 15.85 |
| Perp | UTA `trade` (real-time) | 10.5 | 176 | 69.48 / 78.33 / 87.88 | 1.84 / 20.59 |
| Perp | Classic `/contractMarket/level2` (unbatched) | 1984.9 | 184 | 69.23 / 76.33 / 269.29 | — |
| Perp | Classic `/contractMarket/level2Depth50` (100 ms) | 9.6 | 983 | 71.43 / 72.23 / 74.10 | — |

**Chosen venue stream:** UTA WebSocket V2 `obu` (`depth: "1"`, real-time BBO snapshot) arbitrated over `obu` (`increment@10ms`, 500 levels) plus `trade`.

- Arbitrating `depth: "1"` (`P - M` p50 1.29–1.39 ms) over `increment@10ms` (`P - M` p50 4.18–7.01 ms) by KuCoin's shared `C` sequence delivers 500-level depth plus 3–6 ms faster BBO (100% exact BBO agreement at identical `C`).
- Compared with 100 ms `depth=50` snapshots (UTA or Classic), `increment@10ms` delivers 10× deeper books (500 vs 50 levels), 10× finer update cadence (10 ms vs 100 ms), and 3.8–4.2× smaller messages.
- Compared with Classic unbatched `level2`, UTA `increment@10ms` + `depth: "1"` avoids the 17–23× higher message rate (1,050–1,985 msg/s per symbol), delivers nearly 2–3× lower p99 latency (93–96 ms vs 180–269 ms), requires no `bullet-public` token refresh, and pushes an in-band WebSocket snapshot on subscribe — avoiding Classic Spot's authenticated REST full-snapshot requirement (`/api/v3/market/orderbook/level2` requires signed API credentials).
:::
