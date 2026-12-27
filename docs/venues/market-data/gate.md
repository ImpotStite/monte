# Gate (gate.io) Market Data

Live-only incremental OBU level-book and trade feed for Gate spot and USDT-settled linear perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`GATE.BTCUSDT`) and USDT-settled linear perpetuals (`GATE.BTCUSDTP`) |
| **Subscribed sources** | **Spot:** binary SBE `spot.obu` (`ob.<PAIR>.50`, 20 ms) + `spot.trades` on `wss://api.gateio.ws/ws/v4/ws/spot/sbe`<br>**Perp:** binary SBE `futures.obu` (`ob.<PAIR>.50`, 20 ms) + `futures.trades` on `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe`<br>*(Not subscribed: `book_ticker`, `order_book_update`, or parallel JSON feeds)* |
| **Arbitration** | **None** — single SBE WebSocket connection per category (no BBO-vs-depth, SBE-vs-JSON, or dual-connection arbitration) |
| **Book** | Incremental OBU diffs (`ob.<PAIR>.50`, 50 levels/side at ~20 ms cadence, `U`/`u`-sequenced) plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Mixed; book often leads in bursts** — local trade book-cleaning is **off**. **[RPI trades](../../checklists/new-market-data-source.md#rpi-trades) exist on spot and futures but are not flagged**, so they reach consumers as ordinary trades. The recorded book [leaves RPI orders out](#trades-and-book-alignment) |
| **Per-event updates** | **No** for book (SBE/JSON `obu` depth 50 batches diffs every ~20 ms; depth 400 every 100 ms); **Yes** for trades (SBE/JSON `spot.trades` / `futures.trades` emit one row per fill). |
| **Same-event correlation** | **No** — book rows archive final update ID `u`/`lastID` in `sourceSequence` and new rows retain `firstID`/`U` in `firstUpdateId` when supplied while trades set `sourceSequence = null` and carry `tradeId` (`id`); no order or match ID links trades to each other or to a book diff. |
| **Venue time ⇒ distinct event** | **No** — ~20 ms OBU batches carry one `t`/`t_us` (synthetic minute images use `receivedTimestampNs`, and `eventTimestampNs` is send time), so a trade's `createTimeUs`/`t` routinely differs from the OBU diff reflecting it. |
| **Clock** | Replay on `receivedTimestampNs`; microsecond venue `t` / `createTimeUs` (or JSON `t_us` / `create_time_us`) in `timestampNs` and server send `time` (`time_us`) in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (200 ms book lead) · market-data-only |
| **Units** | Spot in base units; **perpetuals in contracts** scaled via `instrument-metadata.json` (`quanto_multiplier`) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Perpetual sizes are contracts:** replay and live scale `GATE.*P` sizes exclusively via `instrument-metadata.json` (`quanto_multiplier`). The recorder refuses to start if a perpetual's multiplier is missing or mismatched.
- **Bursty trade lag breaks trade-leads-book assumptions:** OBU stays at ~47 ms delay while trades lag in bursts up to 380–645 ms on perpetuals, so 28–49% of trades arrive after the book update that already removed their liquidity. `SourceExchange::trades_lead_the_book` is off and simulation uses a 200 ms book lead.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTC_USDT"}`. Spot and perpetual markets share the same `BASE_QUOTE` spelling, so `category` is required.
- **Instrument ID:** base and quote without the underscore, plus `P` for a perpetual (`GATE.BTCUSDT` for spot, `GATE.BTCUSDTP` for USDT perpetual), defined in `crates/venues/src/gate.rs`.
- **Validation:** at startup (and on config refresh), the recorder refuses unlisted symbols, inverse (base-settled, e.g. BTC-margined) or non-USDT-settled futures contracts, malformed pair names, or duplicate instrument names.
- **Units:** spot sizes are in base units and need no metadata entry. Perpetual sizes are contracts: replay and live consumers scale them by the instrument's `instrument-metadata.json` multiplier (`quanto_multiplier` — e.g. on `GATE.BTCUSDTP`, `10 contracts × 0.0001 = 0.001 BTC`), and by nothing else. The recorder refuses to start if a perpetual's `quanto_multiplier` is missing from or differs from `instrument-metadata.json`.
- **Market definitions:** each segment header carries `instrument`, `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`, `contract_value` (`quanto_multiplier` on perpetuals), `min_size`, and `min_notional` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Subscribed sources, transport, and arbitration

| Category | Endpoint (default) | Book channel | Trade channel | Arbitration |
| --- | --- | --- | --- | --- |
| **Spot** (`GATE_CATEGORY=spot`) | `wss://api.gateio.ws/ws/v4/ws/spot/sbe` (binary SBE) | `spot.obu` (`ob.<PAIR>.50`, 20 ms) | `spot.trades` | None |
| **Perp** (`GATE_CATEGORY=perp`) | `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe` (binary SBE) | `futures.obu` (`ob.<PAIR>.50`, 20 ms) | `futures.trades` | None |

- **No arbitration:** each recorder unit maintains a single SBE (Simple Binary Encoding) WebSocket connection for its category and consumes one Order Book Update (`<prefix>.obu`) channel and one trade channel (`<prefix>.trades`). We do **not** arbitrate across `book_ticker` vs. OBU, SBE vs. JSON, or redundant WebSocket connections.
- **Not subscribed:** `book_ticker` (BBO-only and +2.3 to +7.8 ms slower than `obu.50` in our benchmark) and `order_book_update` are not subscribed.
- **Wire transport & JSON fallback:** control frames (`subscribe`, `unsubscribe`, `pong`, `error`) arrive as JSON text while market-data pushes arrive as binary SBE frames (`templateId = 3` for OBU, `templateId = 2` for trades). Overriding `GATE_SPOT_WS_URL` / `GATE_PERP_WS_URL` to Gate's JSON `?timeUnit=microsecond` endpoints remains supported as a fallback, but JSON is not run concurrently with SBE.

### Book

- **OBU (`ob.<PAIR>.50`):** sends a full 50-level-per-side venue snapshot immediately on subscribe (`full = 1` / `full: true`) followed by incremental updates at ~20 ms cadence (~50 msg/s) carrying `U` (`firstID`) and `u` (`lastID`). Gate explicitly sends zero-size updates for levels that leave the top 50.
- **Minute book images:** the recorder maintains a local book per market and archives a full `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, so `replay::venue_time` returns `None`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Spot trades (`spot.trades`):** emits one trade per frame with explicit aggressor side (SBE `Side` enum `0 = SELL` / `1 = BUY`, or JSON `"buy"` / `"sell"`) and base-unit `amount`.
- **Perpetual trades (`futures.trades`):** emits a repeating group / array of trades per frame with signed contract `size` (positive = buyer-initiated, negative = seller-initiated); the recorder normalizes aggressor side from the sign and stores `abs(size)`.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree.
- **RPI trades are not flagged:** a Retail Price Improvement (RPI) order is a market maker's quote that mainly retail traders can take. Gate has them on spot and futures and shows them only on separate channels (`spot.rpi_obu`, `futures.rpi_obu`), which we do not record. Since 2026-11-26 an API order can opt in to taking them. Neither trade channel says which trades filled one, so these trades replay as ordinary ones and simulated fills may overstate the volume our orders could have had.
  - **How common they are:** in four minutes on 2026-12-27 across five spot and five futures markets, the RPI book had a better price than the recorded book in 359 of 51,577 updates (0.7%). None of 3,479 trades printed between the recorded best bid and ask. An RPI fill at the same price as the recorded book would not show up in this check.
  - **`trade_mode` is not an RPI flag:** this spot trade field says which currencies' order books are combined.
- **Mixed ordering; book often leads in bursts:** measured on 65 seconds of live data on 2026-12-06 across `BTC_USDT` and `ETH_USDT` spot and USDT perpetuals, OBU delay stayed steady (~47 ms median), while the trade stream lagged in bursts (up to 90 ms on spot, 380–645 ms on perpetuals). As a result, 28–36% of spot trades and 35–49% of perpetual trades arrived after the OBU update that had already removed their liquidity (with `t_us > create_time_us`).
- **No local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `false` so late-arriving trades do not erroneously consume fresh resting liquidity; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Microsecond venue timestamps:** SBE binary frames carry microsecond engine timestamps (`t` on OBU — falling back to millisecond conversion if a future schema sends ms `t` — and `createTimeUs` / `t` on trades) stored at nanosecond resolution in `timestampNs` (exposed as `venue_timestamp_ns` during replay), and microsecond server send timestamps (`time`) preserved in `eventTimestampNs` (`null` if `time == 0` or on synthetic minute images). JSON `?timeUnit=microsecond` fallback frames map `result.t_us` / `result.create_time_us` and envelope `time_us` to the same fields.
- **Observed publish lag (`time_us - inner_ts` on live `BTC_USDT`, 2026-12-06):**
  - `spot.obu`: p50 0.48 ms / p99 1.25 ms
  - `spot.trades`: p50 1.19 ms / p99 7.33 ms
  - `futures.obu`: p50 0.52 ms / p99 42.86 ms
  - `futures.trades`: p50 12.67 ms / p99 108.72 ms
- **`supports_venue_time`:** `true` — OBU stays at a steady delay while trades lag in bursts with earlier match times. Monotonic venue-time clamping can produce similar matches to receive time (same rationale as Coinbase); see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **OBU sequence gaps:** on `U > prev_u + 1`, the recorder invalidates the market's local book, stops archiving incrementals for that market, and sends `unsubscribe` + `subscribe` on `<prefix>.obu` to trigger a fresh `full: true` venue snapshot. Three consecutive gaps on one market exit the recorder with an error.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because Gate writes a full venue snapshot on subscribe and a minute book image from its first recording.
- **Connection loss & silence:** any WebSocket error, EOF, `Close` frame, or 60 s of silence loses the connection, and the recorder [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `Snapshot`, resubscribes every market, and re-seeds from the new full `obu` snapshots, writing on into the open segments.
- **Disconnects & backfill:** Gate is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 200 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

Trade delays can exceed 600 ms. The shorter window limits how often a real cancel is
mistaken for a trade, but a later print can count against the queue again. See
[Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#gate-spot-and-perpetual).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `gate_recorder` (`crates/market_data/src/gate/`), run as one systemd unit per category (`monte-recorder-gate-spot` with `GATE_CATEGORY=spot` and `monte-recorder-gate-perp` with `GATE_CATEGORY=perp`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "gate-perp",
    "binary": "gate_recorder",
    "extra_env": {
      "GATE_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTC_USDT" },
      { "category": "perp", "symbol": "ETH_USDT" }
    ]
  }
  ```

  For spot, use `"name": "gate-spot"`, `"GATE_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **`instrument-metadata.json` (required for perpetuals):** every `GATE.*P` instrument must have its `quanto_multiplier` registered in `crates/market_data/config/instrument-metadata.json` (spot markets need no entry):

  ```json
  "GATE.BTCUSDTP": {
    "quantity_multiplier": 0.0001
  }
  ```

  Verify all entries against Gate's live `/api/v4/futures/usdt/contracts` `quanto_multiplier`:

  ```sh
  PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges gate
  ```

- **Strategy `feed_settings` (optional):** Gate books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "GATE.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `GATE_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `GATE_OBU_DEPTH` | `50` | `50` (20 ms cadence) or `400` (100 ms cadence) |
  | `GATE_SPOT_WS_URL` | `wss://api.gateio.ws/ws/v4/ws/spot/sbe` | Optional spot WebSocket override (JSON `wss://api.gateio.ws/ws/v4/?timeUnit=microsecond` also supported; tests default to local fakes) |
  | `GATE_PERP_WS_URL` | `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe` | Optional perp WebSocket override (JSON `wss://fx-ws.gateio.ws/v4/ws/usdt?timeUnit=microsecond` also supported) |
  | `GATE_WS_URL` | *(none)* | Fallback WebSocket override for both categories |
  | `GATE_REST_URL` | `https://api.gateio.ws` | Optional REST endpoint override |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/gate/<category>/events/<PAIR>/YYYY/MM/DD/<start>_<end>.avro
```

- Example: `gate/perp/events/BTC_USDT/2026/12/06/...avro`.
- **Schema:** [gate_market_event.avsc](../../../crates/market_data/schemas/gate_market_event.avsc), replayed via `crates/market_data/src/replay/gate.rs` and the shared `level_archive` reader.

::: details Feed and transport benchmark (2026-12-06)
Gate offers four public book channels (`obu` 50-level, `obu` 400-level, `order_book_update`, and `book_ticker`) over JSON WebSocket and binary SBE WebSocket endpoints (`wss://api.gateio.ws/ws/v4/ws/spot/sbe` and `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe`). We benchmarked them side by side on live `BTC_USDT` spot and USDT perpetual streams for 30 seconds each on 2026-12-06 from the same host:

| Category | Feed / transport | Rate (msg/s) | Avg size (B/msg) | `rx - inner_ts` p50 / p90 / p99 (ms) | `pub - inner_ts` p50 / p99 (ms) | Matched `u` delta vs JSON `obu.50` p50 (ms) |
| --- | --- | ---: | ---: | --- | --- | ---: |
| Spot | JSON `spot.obu` (`ob.*.50`, 20 ms) | 44.7 | 335 | 71.41 / 71.77 / 73.39 | 0.48 / 1.25 | 0.00 (baseline) |
| Spot | JSON `spot.obu` (`ob.*.400`, 100 ms) | 10.2 | 658 | 72.13 / 72.79 / 78.40 | 1.16 / 2.79 | +0.45 |
| Spot | JSON `spot.order_book_update` (100 ms) | 10.1 | 806 | 71.47 / 72.15 / 73.08 | 1.34 / 2.99 | -0.16 |
| Spot | JSON `spot.book_ticker` (BBO only) | 11.3 | 258 | 74.81 / 81.64 / 99.65 | 4.46 / 29.62 | +2.32 |
| Spot | SBE `spot.obu` (`ob.*.50`, 20 ms) | 41.5 | 193 | 68.65 / 69.46 / 70.61 | — | -2.22 (`n=1245`) |
| Perp | JSON `futures.obu` (`ob.*.50`, 20 ms) | 55.0 | 408 | 71.63 / 72.63 / 119.95 | 0.52 / 42.86 | 0.00 (baseline) |
| Perp | JSON `futures.obu` (`ob.*.400`, 100 ms) | 11.5 | 880 | 71.65 / 74.13 / 138.05 | 1.44 / 49.28 | -0.76 |
| Perp | JSON `futures.order_book_update` (20 ms, 20 lvls) | 52.0 | 479 | 73.31 / 76.39 / 117.63 | 1.82 / 40.83 | +1.10 |
| Perp | JSON `futures.book_ticker` (BBO only) | 44.8 | 249 | 79.60 / 89.47 / 177.84 | 4.80 / 89.26 | +7.80 |
| Perp | SBE `futures.obu` (`ob.*.50`, 20 ms) | 51.7 | 286 | 71.27 / 72.27 / 98.17 | — | +0.16 (`n=1552`) |

**Chosen feed:** binary SBE `spot.obu` / `futures.obu` at depth 50 (`ob.<PAIR>.50`, 20 ms) plus SBE `spot.trades` / `futures.trades` (with JSON `?timeUnit=microsecond` retained as an override fallback).

- Among book channels, `obu.50` delivers 5× higher cadence than spot `order_book_update` / `obu.400` (20 ms vs 100 ms), 2.5× deeper book and 1.10 ms lower matched-`u` latency than perp `order_book_update` (50 vs 20 levels), and avoids `book_ticker`'s BBO-only limit and 2.3–7.8 ms extra publish lag. It also sends a full in-band WebSocket snapshot on subscribe without REST snapshot stitching.
- Binary SBE `obu.50` reduces spot matched-`u` p50 latency by 2.22 ms and unmatched `rx - inner_ts` p99 from 73.39 ms to 70.61 ms (-2.78 ms) with 42% smaller wire size (193 B vs 335 B). On USDT perpetuals, matched-`u` p50 is essentially flat (+0.16 ms) while unmatched `rx - inner_ts` p99 drops from 119.95 ms to 98.17 ms with 30% smaller wire size (286 B vs 408 B). The decoder honors SBE `blockLength` and repeating-group `blockLength` so trailing schema additions remain compatible.
:::
