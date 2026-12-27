# QFEX Market Data

Live-only 500 ms pulsed L2 order book and real-time public trade stream for QFEX perpetual markets over public WebSocket (`wss://mds.qfex.com`).

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`QFEX.AAPLUSDP`, `QFEX.NVDAUSDP`, `QFEX.US100USDP`, `QFEX.GOLDUSDP`, `QFEX.BRKBUSDP`) |
| **Book** | 500 ms pulsed full 20-level L2 snapshots (`level2`), displayed liquidity only (private resting orders excluded by QFEX); shallow image (`caps_book_depth = false`) |
| **Trades vs. book** | **Local cleaning** (`trades_lead_the_book = true`): real-time `trade` prints arrive 167–497 ms before the next 500 ms `level2` snapshot that reflects them. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27. Hidden (`dark`) orders can fill ordinary takers, and those trades are not flagged |
| **Per-event updates** | **No** for book (`level2` pulses conflated top-20 snapshots every 500 ms); **Yes** for trades (`trade` emits per-match prints in real time; private-on-private matches are omitted). |
| **Same-event correlation** | **No** — `sourceSequence` (`sequence`) is a per-connection monotonic counter across all subscribed channels and symbols, and `trade` archives `tradeId` (`trade_id`, UUID) and `executionType`, but no order or match ID groups fills from one sweep or links them to the `level2` snapshot reflecting them. |
| **Venue time ⇒ distinct event** | **No** — `trade` stamps real-time match `time` while `level2` stamps the 500 ms snapshot `time` (~45 ms higher publish latency than `trade`), so a trade and the subsequent `level2` snapshot reflecting it carry different `timestampNs` values. |
| **Clock** | Replay on `receivedTimestampNs`; both `level2` and `trade` preserve nanosecond RFC3339 `time` in `timestampNs` (`venue_timestamp_ns`); `supports_venue_time`: **yes** |
| **Seeding & backfill** | Seeds on the first 500 ms `level2` snapshot (`feed_waits_for_a_snapshot = true`); **live-only** (no backfill) |
| **Simulation & trading** | **Simulatable** (`QueueModel::Levels`, `images = true`, `book_lead_ns = 0`) · [QFEX Order Entry](../order-entry/qfex.md) |
| **Units** | Base units (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **Displayed liquidity only:** QFEX omits private (`dark: true`) hidden resting orders — undisplayed liquidity that can still fill incoming orders without appearing on the public book — from public `level2` snapshots and omits private-on-private executions from the public `trade` tape, so public depth can understate true executable liquidity.
- **500 ms pulsed book vs. real-time trades:** `level2` refreshes every 500 ms (and has ~45 ms higher publish latency than `trade`), while `trade` prints in real time. `trades_lead_the_book` is `true` so the Feed reflects fills immediately between snapshots, and venue time can clamp late snapshots to the preceding trade’s time.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** QFEX contract symbol (`{"symbol": "AAPL-USD"}`, `"US100-USD"`, `"GOLD-USD"`, `"BRK.B-USD"`), resolved via `GET https://api.qfex.com/refdata`.
- **Instrument ID:** `<BASE><QUOTE>P` with non-alphanumeric characters stripped (`AAPL-USD` → `QFEX.AAPLUSDP`, `US100-USD` → `QFEX.US100USDP`, `BRK.B-USD` → `QFEX.BRKBUSDP`, `SKHYNIX-KRW` → `QFEX.SKHYNIXKRWP`), defined in `crates/venues/src/qfex.rs`.
- **Market definitions:** each segment header embeds `instrument`, `venue_symbol`, `clob_pair_id`, `base`, `quote`, `margin_asset`, `product_category`, `price_tick`, `quantity_step`, `min_quantity`, `max_quantity`, and `default_max_leverage` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Pulsed 20-level snapshots (`level2`):** `wss://mds.qfex.com` publishes full 20-level bid/ask snapshots every 500 ms with `sequence` (per-connection monotonic integer) and nanosecond RFC3339 `time`.
- **Stream choice (`level2` vs. `bbo`):** live measurements (2026-12-12) show `bbo` pulses on the exact same 500 ms cadence and `time` as `level2` with only 1 level per side, so `level2` strictly dominates `bbo` and `qfex_recorder` subscribes to `["level2", "trade"]` only.
- **No depth cap:** `caps_book_depth` is `false` because every `level2` message is already a shallow 20-level snapshot.

### Trades and book alignment

- **Public trades (`trade`):** carry `trade_id` (UUID), `sequence`, nanosecond RFC3339 `time`, `symbol`, `price`, `size`, aggressor `side` (`BUY`/`SELL`), and `execution_type` (`NEW` or `LIQUIDATION`).
- **Book vs. trades & simulation:** measured 2026-12-12 on live `wss://mds.qfex.com`, real-time trades arrive 167–497 ms before the next 500 ms `level2` snapshot that reflects them, so the Engine applies trades locally (`trades_lead_the_book = true`; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades)) and simulation uses `QueueModel::Levels` configured for full book images rather than incremental diffs (`images = true`) with zero book lead (`book_lead_ns = 0`); see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Both `level2` and `trade` archive QFEX's nanosecond RFC3339 `time` in `timestampNs` (exposed as `venue_timestamp_ns`).
- **Venue time:** `supports_venue_time` is `true`. Live measurements showed `level2` snapshots carry ~45 ms higher publish latency than `trade` prints (median `recv - venue` 119 ms for `level2` vs. 74 ms for `trade`), so trades can arrive before an L2 snapshot with an earlier venue timestamp; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **Sequence tracking:** QFEX assigns a single per-connection monotonic `sequence` across all subscribed channels and symbols. On any gap (`seq > prev + 1`), the recorder logs a warning; the next 500 ms full `level2` snapshot refreshes every book cleanly.
- **Seeding:** `feed_waits_for_a_snapshot` is `true`; consumers seed on the first `level2` snapshot.
- **Heartbeats & disconnects:** sends WebSocket pings every 20 s and exits with an error on close, read error, or silence beyond the default limit so systemd restarts it.
- **Feed validity** (unseeded, stale, crossed, gapped) follows [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

The model sees 20 levels per side every 500 ms. Real-time prints can advance the
queue hundreds of milliseconds before the next image shows the change.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary & code:** `qfex_recorder` (`crates/market_data_recorder/src/bin/qfex_recorder.rs`), recorder in `crates/market_data/src/qfex.rs`, market definitions in `crates/venues/src/qfex.rs`, replay in `crates/market_data/src/replay/qfex.rs`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "qfex",
    "binary": "qfex_recorder",
    "instruments": [
      { "symbol": "US100-USD" },
      { "symbol": "GOLD-USD" },
      { "symbol": "NVDA-USD" },
      { "symbol": "AAPL-USD" }
    ]
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `QFEX_REST_URL` | `https://api.qfex.com` | REST base URL for `/refdata` (alias `QFEX_API_URL`) |
  | `QFEX_WS_URL` | `wss://mds.qfex.com` | Public Market Data WebSocket URL (alias `QFEX_MDS_WS_URL`) |

::: details Local smoke-test command
```bash
printf '{"instruments":[{"symbol":"US100-USD"},{"symbol":"NVDA-USD"}]}\n' > /tmp/qfex-recorded.json
MARKET_DATA_ROOT=/tmp/qfex-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/qfex-recorded.json \
RUN_SECONDS=15 \
cargo run -p monte-market-data-recorder --bin qfex_recorder
```
:::

### Output

```text
MARKET_DATA_ROOT/qfex/events/<market_dir>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Schema:** [qfex_market_event.avsc](../../../crates/market_data/schemas/qfex_market_event.avsc).

### Venue documentation

- [QFEX API Documentation](https://docs.qfex.com/api-reference/introduction)
- [QFEX Pulsed Order Book](https://docs.qfex.com/websocket/channels/mds/orderbook)
- [QFEX Public Trades](https://docs.qfex.com/websocket/channels/mds/trades)
