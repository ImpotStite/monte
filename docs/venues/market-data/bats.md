# Cboe BZX (BATS) Market Data (via Databento)

US equities market data on Cboe BZX (BATS) recorded via Databento under venue ID `BATS`, across two `BATS.PITCH` (Cboe BZX Depth) subscriptions (10-level depth and full L3 order-by-order). For Databento's blended US equities feed (`EQUS.MINI`, venue `DB`), see [Databento Blended Markets](databento.md).

| | |
| --- | --- |
| **Products & IDs** | US equities, namespaced by subscription: `BATS.DBMBP10.SPY`, `BATS.DBMBO.SPY` |
| **Book** | 10-level images (`MBP-10`) or full L3 order-by-order (`MBO` + 1-minute snapshots); not depth-capped |
| **Trades vs. book** | **No local trade cleaning** — the Engine does not apply trades to the book (`MBO` carries trades inline). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. Cboe offers RPI orders on BYX and EDGX, not on this exchange (BZX) |
| **Per-event updates** | **Yes** for `MBO` (full L3 order-by-order on `BATS.PITCH`; `Fill` archived only); **No** for `MBP-10` (top 10 levels + trades only). |
| **Same-event correlation** | In archive: **yes** for `MBO` (`flags` preserves `F_LAST`, plus `sourceSequence` and `tsEventNs`); **partial** for `MBP-10` (`flags` dropped; `sourceSequence` and `tsEventNs` archived). Downstream (`MarketDataUpdate`): **no** (`flags` and `sourceSequence` are not exposed; packets group by `tsRecvNs`). |
| **Venue time ⇒ distinct event** | **Yes** on `tsEventNs` (single Cboe BZX matching engine; excludes `F_SNAPSHOT` seed records). |
| **Clock** | Replay on `tsRecvNs` (**Databento's gateway clock**, not our host); `tsEventNs` preserved; `supports_venue_time`: **no** |
| **Seeding & backfill** | `MBP-10` valid immediately; `MBO` seeds via `use_snapshot(true)` + 1-minute snapshots; **backfillable** via Databento historical API |
| **Simulation & trading** | **Signals only** — no queue model or order-entry adapter (simulation refuses orders on `BATS.*`) |
| **Units** | Shares (base units; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart the unit after editing `instruments` |

::: warning Watch out
- **Not simulatable for execution:** `BATS.*` instruments drive signals in signal sampling and simulation, but `QueueModel::for_instrument` returns none, so the simulator refuses orders placed on Cboe BZX instruments.
- **Replay clock is Databento's gateway (`ts_recv`), not our host:** unlike every other WebSocket venue (which replays on local recorder receive time), `tsRecvNs` reflects arrival at Databento's gateway. Live runs still use the strategy's local receive time.
- **Unknown trade sides (`N`) are inferred:** some equity prints (such as hidden midpoint fills or unattributed reports) arrive with aggressor side `N`; raw `N` is archived, and live/replay infer buy/sell from the current BBO and fall back to the tick rule (comparing the print price to the previous trade).
- **MBO backfills download pre-window volume:** seeding `MBO` defaults to the prior `20:30 America/New_York` closed window, which incurs metered historical data volume before `WRITE_START_NS`.
:::

## How the Feed Works

### Instruments

Each `(dataset, schema)` subscription is its own namespace, so the same share recorded on both subscriptions becomes distinct instruments:

| Dataset | Schema (`DATABENTO_SCHEMA`) | Namespace | Book | Trades |
| --- | --- | --- | --- | --- |
| `BATS.PITCH` | `mbp-10` *(default)* | `DBMBP10` | Market-by-Price top 10 aggregated levels on Cboe BZX Depth (`MBP-10`) | Cboe BZX Depth prints (publisher 5) |
| `BATS.PITCH` | `mbo` | `DBMBO` | Full L3 Market-by-Order (`MBO`, individual resting orders with queue position) on Cboe BZX Depth + 1-minute snapshots in `snapshots/` | Inline `MBO` `Trade` records (`Fill` records are archived without emitting duplicate trades or book reductions) |

Other DBN schemas (`MBP-1`, `OHLCV`, `TBBO`, `BBO`, `Statistics`, `Status`) are not recorded. Databento does not offer a separate `BATS.BASIC` dataset; `BATS.PITCH` is the single Cboe BZX feed. (Cboe's other US equities exchanges — BYX `BATY.PITCH`, [EDGX](edgx.md) `EDGX.PITCH`, and EDGA `EDGA.PITCH` — are separate datasets.)

- **Native ID:** `raw_symbol`, trimmed and uppercase (e.g. `{"raw_symbol": "SPY"}`).
- **Instrument ID:** `BATS.<namespace>.<symbol>`, keeping only letters and digits in `<symbol>` (`BRK.B` on `BATS.PITCH` `mbo` → `BATS.DBMBO.BRKB`). Split on the first dot only (`DBMBO.BRKB`). Defined in `crates/venues/src/databento.rs`.
- **No pre-start symbol lookup:** Databento's only symbol lookup is its keyed historical API, so the live recorder exits with an error if the gateway rejects a symbol or fails to send a symbol mapping for every configured symbol within 60 s. A backfill's historical requests refuse an unknown symbol themselves.
- **Market definitions:** each segment header embeds instrument, raw symbol, dataset, kind, base, and quote under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Level subscription (`MBP-10`):** resolves to `SourceExchange::Other("BATS")`. Every book message is a full top-10 `BookSnapshot`, so the feed is complete on the first book packet.
- **Order-by-order subscription (`MBO`):** resolves to `SourceExchange::DatabentoMbo("BATS")` (`is_order_by_order() == true`, `feed_waits_for_a_snapshot() == true`).
  - Live recording connects with `use_snapshot(true)` to seed resting orders, writes every raw MBO record (`Add`, `Modify`, `Cancel`, `Clear`, `Trade`, `Fill`) to `events/`, and emits a full resting-book snapshot every minute (to `snapshots/` and live as `RecorderBookSnapshot`) once complete (`F_SNAPSHOT`→`F_LAST`, `Clear`, or archived snapshot).
  - Replay seeds from the latest snapshot at or before the start time, fast-forwards to the start, and runs the same `MboBookState` normalizer live uses. Snapshots preserve each order's `queueSequence` and `nextQueueSequence` so replay matches live `queue_sequence` values.
- **Engine handling:** neither `Other("BATS")` nor `DatabentoMbo("BATS")` is capped by `max_book_depth_bps` or applies trades to the book; `MBO` gets the Engine's order-by-order stale-order and snapshot guards. See [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps) and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

::: details Measured `BATS.PITCH` `mbp-10` vs. `mbo` benchmark (2026-12-04)
Measured on `SPY` across market open (2026-12-04 14:30:00–14:32:00 UTC); both derive from the same Cboe BZX Depth stream and reconstructed identical top-10 levels and trade counts:

| Schema | `tsRecvNs - tsEventNs` p50 / p90 / p99 / max | Events (2 min) | Avro size |
| --- | --- | ---: | ---: |
| `mbp-10` + `trades` | 26.6 / 31.9 / 43.4 / 111.0 µs | 83,866 (83,072 book + 794 trades) | 2.76 MB |
| `mbo` | 27.0 / 35.9 / 48.8 / 111.0 µs | 106,355 (794 inline trades; + 2 snapshots: 81 & 352 orders) | 2.57 MB (+ 5.7 KB snapshots) |

Live gateway-to-host delivery latency has not yet been benchmarked.
:::

### Trades and book alignment

- **One trade per message:** from `Trades` (`MBP-10`) or inline `Action::Trade` (`MBO`). `MBO` `Action::Fill` records are archived but ignored downstream because Databento already pairs each fill with a `Cancel` for book removal and a `Trade` for the execution print.
- **Publishers:** `BATS.PITCH` has a single publisher (publisher 5, Cboe BZX Depth), so `trade_publishers` is empty in `crates/venues/src/databento.rs` and the instrument carries every trade.
- **Side inference:** prints with side `N` (unattributed or hidden executions) are archived raw; live and replay infer `Buy`/`Sell` from the current BBO, falling back to the tick rule (whether the print price moved up or down from the prior trade). Prints without positive price and size are dropped (`level_events::is_print`); see [Trades](../../architecture/venue-book-messages.md#trades).

### Clock and latency

- **Replay clock:** `tsRecvNs` (Databento's gateway receive time `ts_recv`), with matching-engine `tsEventNs` preserved. See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **Live clock:** strategy receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).

## Gaps and Validity

- **Seeding:**
  - `MBP-10` needs no seeding — every book packet is a full top-10 image.
  - `MBO` seeds on connect via `use_snapshot(true)` and emits a `RecorderBookSnapshot` (and writes to `snapshots/`) every minute so mid-session live consumers and replays seed within 1 minute; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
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
- **`production-services.json` recorder entry** (example for `BATS.PITCH` `mbo`):

  ```json
  {
    "name": "bats-mbo",
    "binary": "databento_recorder",
    "extra_env": {
      "DATABENTO_DATASET": "BATS.PITCH",
      "DATABENTO_SCHEMA": "mbo"
    },
    "instruments": [
      { "raw_symbol": "SPY" },
      { "raw_symbol": "QQQ" }
    ]
  }
  ```

  For `MBP-10`, omit `DATABENTO_SCHEMA` or set `"mbp-10"`. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart the unit after editing `instruments`.

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `DATABENTO_API_KEY` | Yes | *(none)* | Set in `/etc/monte/monte.env` (never in `extra_env`) |
  | `DATABENTO_DATASET` | Yes | *(none)* | `BATS.PITCH` |
  | `DATABENTO_SCHEMA` | No | `mbp-10` | `mbp-10` (default) or `mbo` |
  | `DATABENTO_HISTORICAL_URL` | No | `https://hist.databento.com` | Historical API endpoint for `databento_backfill` |
  | `DATABENTO_MBO_SEED_START_NS` | No | Prior `20:30 ET` | Override MBO backfill seed start (only use a timestamp known to start empty or contain a `Clear`) |

### Output

```text
MARKET_DATA_ROOT/
  bats/
    <namespace: dbmbp10 | dbmbo>/
      events/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
      snapshots/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro   # MBO only
```

- **Locks & live bus:** each subscription locks only its own namespace directory, so `DBMBP10` (`mbp-10`) and `DBMBO` (`mbo`) can record side by side. The live bus source is `BATS`, with namespaced symbols (`DBMBP10.SPY`, `DBMBO.SPY`).
- **Schemas:** all subscriptions share [databento_market_event.avsc](../../../crates/market_data/schemas/databento_market_event.avsc) (union branches `Bbo`, `Trade`, `Book`, `Mbo`, each keeping `publisherId`); MBO snapshots use [databento_orderbook_snapshot.avsc](../../../crates/market_data/schemas/databento_orderbook_snapshot.avsc).

### Backfill

`databento_backfill` (`monte-market-data-backfill`) backfills `[WRITE_START_NS, WRITE_END_NS)` for the symbols in `MARKET_DATA_RECORDED_INSTRUMENTS` into the exact same segment layout as live recording:

- For `MBO`, it seeds from `DATABENTO_MBO_SEED_START_NS` (default: most recent `20:30 America/New_York` — `01:30 UTC` EST / `00:30 UTC` EDT — inside Cboe BZX's `20:00–02:30 ET` closed window before early order acceptance starts at `02:30 ET` and trading at `04:00 ET`) up to `WRITE_START_NS`, writes an initial snapshot at `WRITE_START_NS`, and writes 1-minute snapshots across the range.
- See [Data Backfill — Databento](../../operations/data-backfill/README.md#databento) for `backfill.py` usage and the stage/verify/promote workflow.
