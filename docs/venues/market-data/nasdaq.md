# NASDAQ Market Data (via Databento)

US equities market data on NASDAQ recorded via Databento under venue ID `XNAS`, across three `(dataset, schema)` subscriptions (top-of-book, 10-level depth, and full L3 order-by-order). For Databento's blended US equities feed (`EQUS.MINI`, venue `DB`), see [Databento Blended Markets](databento.md).

| | |
| --- | --- |
| **Products & IDs** | US equities, namespaced by subscription: `XNAS.DBCMBP1.SPY`, `XNAS.DBMBP10.SPY`, `XNAS.DBMBO.SPY` |
| **Book** | Top-of-book (`CMBP-1`), 10-level images (`MBP-10`), or full L3 order-by-order (`MBO` + 1-minute snapshots); not depth-capped |
| **Trades vs. book** | **No local trade cleaning** — the Engine does not apply trades to the book (`MBO` carries trades inline). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none found for the main Nasdaq exchange on 2026-12-27. We record no flag for them |
| **Per-event updates** | **Yes** for `MBO` (full L3 order-by-order; `Fill` archived only); **No** for `MBP-10` (top 10 levels + trades only) and `CMBP-1` (BBO + trades only). |
| **Same-event correlation** | In archive: **yes** for `MBO` (`flags` preserves `F_LAST`, plus `sourceSequence` and `tsEventNs`); **partial** for `MBP-10` (`flags` dropped; `sourceSequence` and `tsEventNs` archived); **no** for `CMBP-1` (no `flags` or `sourceSequence`). Downstream (`MarketDataUpdate`): **no** (`flags` and `sourceSequence` are not exposed; packets group by `tsRecvNs`). |
| **Venue time ⇒ distinct event** | **Yes** on `tsEventNs` for `XNAS.ITCH` (`MBO`, `MBP-10`) and Nasdaq publisher 81 on `XNAS.BASIC` (single matching engine; excludes `F_SNAPSHOT` seed records and archived `XNAS.BASIC` off-exchange publishers 82/83). |
| **Clock** | Replay on `tsRecvNs` (**Databento's gateway clock**, not our host); `tsEventNs` preserved; `supports_venue_time`: **no** |
| **Seeding & backfill** | `CMBP-1`/`MBP-10` valid immediately; `MBO` seeds via `use_snapshot(true)` + 1-minute snapshots; **backfillable** via Databento historical API |
| **Simulation & trading** | **Signals only** — no queue model or order-entry adapter (simulation refuses orders on `XNAS.*`) |
| **Units** | Shares (base units; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart the unit after editing `instruments` |

::: warning Watch out
- **Not simulatable for execution:** `XNAS.*` instruments drive signals in signal sampling and simulation, but `QueueModel::for_instrument` returns none, so the simulator refuses orders placed on NASDAQ instruments.
- **Replay clock is Databento's gateway (`ts_recv`), not our host:** unlike every other WebSocket venue (which replays on local recorder receive time), `tsRecvNs` reflects arrival at Databento's gateway. Live runs still use the strategy's local receive time.
- **Unknown trade sides (`N`) are inferred:** some equity prints (such as hidden midpoint fills or unattributed reports) arrive with aggressor side `N`; raw `N` is archived, and live/replay infer buy/sell from the current BBO and fall back to the tick rule (comparing the print price to the previous trade).
- **MBO backfills download pre-window volume:** seeding `MBO` defaults to the prior `20:30 America/New_York` maintenance pause, which incurs metered historical data volume before `WRITE_START_NS`.
:::

## How the Feed Works

### Instruments

Each `(dataset, schema)` subscription is its own namespace, so the same share recorded on multiple subscriptions becomes distinct instruments:

| Dataset | Schema (`DATABENTO_SCHEMA`) | Namespace | Book | Trades |
| --- | --- | --- | --- | --- |
| `XNAS.BASIC` | `cmbp-1` *(default)* | `DBCMBP1` | Nasdaq Consolidated Market-by-Price top level (`CMBP-1`, best bid/ask) | Nasdaq lit prints only (publisher 81). PSX, Texas, and FINRA/Nasdaq TRF (Trade Reporting Facility for off-exchange dark-pool and wholesaler prints) publishers 82 and 83 are archived but filtered out so consumers see lit Nasdaq flow only. |
| `XNAS.ITCH` | `mbp-10` *(default)* | `DBMBP10` | Market-by-Price top 10 aggregated levels on Nasdaq TotalView-ITCH (`MBP-10`) | All Nasdaq TotalView prints |
| `XNAS.ITCH` | `mbo` | `DBMBO` | Full L3 Market-by-Order (`MBO`, individual resting orders with queue position) + 1-minute snapshots in `snapshots/` | Inline `MBO` `Trade` records (`Fill` records are archived without emitting duplicate trades or book reductions) |

Other DBN schemas (`OHLCV`, `TBBO`, `BBO`, `Imbalance`, `Statistics`, `Status`) are not recorded.

- **Native ID:** `raw_symbol`, trimmed and uppercase (e.g. `{"raw_symbol": "SPY"}`).
- **Instrument ID:** `XNAS.<namespace>.<symbol>`, keeping only letters and digits in `<symbol>` (`BRK.B` on `XNAS.ITCH` `mbo` → `XNAS.DBMBO.BRKB`). Split on the first dot only (`DBMBO.BRKB`). Defined in `crates/venues/src/databento.rs`.
- **No pre-start symbol lookup:** Databento's only symbol lookup is its keyed historical API, so the live recorder exits with an error if the gateway rejects a symbol or fails to send a symbol mapping for every configured symbol within 60 s.
- **Market definitions:** each segment header embeds instrument, raw symbol, dataset, kind, base, and quote under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Level/BBO subscriptions (`CMBP-1`, `MBP-10`):** resolve to `SourceExchange::Other("XNAS")`. Every book message is a full top-1 or top-10 `BookSnapshot`, so the feed is complete on the first book packet. (`CMBP-1` has no sequence number or order counts, which are recorded as absent / zero.)
- **Order-by-order subscription (`MBO`):** resolves to `SourceExchange::DatabentoMbo("XNAS")` (`is_order_by_order() == true`, `feed_waits_for_a_snapshot() == true`).
  - Live recording connects with `use_snapshot(true)` to seed resting orders, writes every raw MBO record (`Add`, `Modify`, `Cancel`, `Clear`, `Trade`, `Fill`) to `events/`, and emits a full resting-book snapshot every minute (to `snapshots/` and live as `RecorderBookSnapshot`) once complete (`F_SNAPSHOT`→`F_LAST`, `Clear`, or archived snapshot).
  - Replay seeds from the latest snapshot at or before the start time, fast-forwards to the start, and runs the same `MboBookState` normalizer live uses. Snapshots preserve each order's `queueSequence` and `nextQueueSequence` so replay matches live `queue_sequence` values.
- **Engine handling:** neither `Other("XNAS")` nor `DatabentoMbo("XNAS")` is capped by `max_book_depth_bps` or applies trades to the book; `MBO` gets the Engine's order-by-order stale-order and snapshot guards.

::: details Measured `XNAS.ITCH` `mbp-10` vs. `mbo` benchmark (2026-12-04)
Measured on `SPY` across market open (2026-12-04 14:30:00–14:32:00 UTC); both derive from the same Nasdaq ITCH capture and reconstructed identical top-10 levels and trade counts:

| Schema | `tsRecvNs - tsEventNs` (`tsInDelta`) p50 / p90 / p99 / max | Events (2 min) | Avro size |
| --- | --- | ---: | ---: |
| `mbp-10` + `trades` | 167.0 / 169.1 / 175.2 / 2,319.1 µs | 87,713 (86,170 book + 1,543 trades) | 2.68 MB |
| `mbo` | 167.2 / 168.9 / 175.4 / 2,319.1 µs | 206,604 (+ 2 snapshots: 163 & 1,376 orders) | 4.58 MB (+ 17 KB snapshots) |

Live gateway-to-host delivery latency has not yet been benchmarked (requires a live `XNAS.ITCH` license).
:::

### Trades and book alignment

- **One trade per message:** from `Trades` (`CMBP-1`/`MBP-10`) or inline `Action::Trade` (`MBO`). `MBO` `Action::Fill` records are archived but ignored downstream because Databento already pairs each fill with a `Cancel` for book removal and a `Trade` for the execution print.
- **Publisher filtering:** controlled by `trade_publishers` in `crates/venues/src/databento.rs` (publisher 81 only on `XNAS.BASIC`; all publishers on `XNAS.ITCH`). Filtered-out prints still consume a publisher sequence as an empty envelope and never enter side inference.
- **Side inference:** prints with side `N` (unattributed or hidden executions) are archived raw; live and replay infer `Buy`/`Sell` from the current BBO, falling back to the tick rule (whether the print price moved up or down from the prior trade). Prints without positive price and size are dropped (`level_events::is_print`).

### Clock and latency

- **Replay clock:** `tsRecvNs` (Databento's gateway receive time `ts_recv`), with matching-engine `tsEventNs` preserved. See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **Live clock:** strategy receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).

## Gaps and Validity

- **Seeding:**
  - `CMBP-1` and `MBP-10` need no seeding — every book packet is a full image.
  - `MBO` seeds on connect via `use_snapshot(true)` and emits a `RecorderBookSnapshot` every minute so mid-session live consumers and replays seed within 1 minute; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Backfill fills gaps:** any recorder downtime can be backfilled from Databento's historical API (see [Backfill](#backfill)).
- **Unresolved symbols:** the live recorder exits with an error if any configured symbol fails to map within 60 s.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The simulator
has no queue model for this feed. Recorded order priority alone does not enable
simulated fills. The feed can still drive Signals in strategy simulation.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `databento_recorder` (`crates/market_data/src/databento.rs`). Each unit records one `(dataset, schema)` pair on its own live session; `services.py validate` requires `DATABENTO_DATASET` in `extra_env` and rejects duplicate `(dataset, schema)` units.
- **`production-services.json` recorder entry** (example for `XNAS.ITCH` `mbo`):

  ```json
  {
    "name": "xnas-mbo",
    "binary": "databento_recorder",
    "extra_env": {
      "DATABENTO_DATASET": "XNAS.ITCH",
      "DATABENTO_SCHEMA": "mbo"
    },
    "instruments": [
      { "raw_symbol": "SPY" },
      { "raw_symbol": "QQQ" }
    ]
  }
  ```

  For `XNAS.BASIC`, set `"DATABENTO_DATASET": "XNAS.BASIC"` (omit `DATABENTO_SCHEMA` or set `"cmbp-1"`). For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart the unit after editing `instruments`.

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `DATABENTO_API_KEY` | Yes | *(none)* | Set in `/etc/monte/monte.env` (never in `extra_env`) |
  | `DATABENTO_DATASET` | Yes | *(none)* | `XNAS.BASIC` or `XNAS.ITCH` |
  | `DATABENTO_SCHEMA` | No | `cmbp-1` / `mbp-10` | For `XNAS.ITCH`: `mbp-10` (default) or `mbo` |
  | `DATABENTO_HISTORICAL_URL` | No | `https://hist.databento.com` | Historical API endpoint for `databento_backfill` |
  | `DATABENTO_MBO_SEED_START_NS` | No | Prior `20:30 ET` | Override MBO backfill seed start (only use a timestamp known to start empty or contain a `Clear`) |

### Output

```text
MARKET_DATA_ROOT/
  xnas/
    <namespace: dbcmbp1 | dbmbp10 | dbmbo>/
      events/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
      snapshots/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro   # MBO only
```

- **Locks & live bus:** each subscription locks only its own namespace directory, so `DBMBP10` and `DBMBO` can record side by side. The live bus source is `XNAS`, with namespaced symbols (`DBCMBP1.SPY`, `DBMBP10.SPY`, `DBMBO.SPY`).
- **Schemas:** all subscriptions share [databento_market_event.avsc](../../../crates/market_data/schemas/databento_market_event.avsc) (union branches `Bbo`, `Trade`, `Book`, `Mbo`, each keeping `publisherId`); MBO snapshots use [databento_orderbook_snapshot.avsc](../../../crates/market_data/schemas/databento_orderbook_snapshot.avsc).

### Backfill

`databento_backfill` (`monte-market-data-backfill`) backfills `[WRITE_START_NS, WRITE_END_NS)` for the symbols in `MARKET_DATA_RECORDED_INSTRUMENTS` into the exact same segment layout as live recording:

- For `MBO`, it seeds from `DATABENTO_MBO_SEED_START_NS` (default: most recent `20:30 America/New_York` — `01:30 UTC` EST / `00:30 UTC` EDT — inside Nasdaq's daily `20:00–21:00 ET` pause) up to `WRITE_START_NS`, writes an initial snapshot at `WRITE_START_NS`, and writes 1-minute snapshots across the range.
- See [Data Backfill — Databento](../../operations/data-backfill/README.md#databento) for `backfill.py` usage and the stage/verify/promote workflow.
