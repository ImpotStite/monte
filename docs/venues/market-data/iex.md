# IEX Market Data (via Databento)

US equities market data on IEX recorded via Databento under venue ID `IEXG` (`IEXG.TOPS`, top-of-book `MBP-1` plus `Trades`, historical-only on Databento's live gateway since 2025-02-01). For Databento's blended US equities feed (`EQUS.MINI`, venue `DB`), see [Databento Blended Markets](databento.md).

| | |
| --- | --- |
| **Products & IDs** | US equities, namespaced under `IEXG.DBMBP1.<symbol>` (e.g. `IEXG.DBMBP1.SPY`) |
| **Book** | Top-of-book (`MBP-1`) on IEX TOPS (no L2/L3 depth schema available); not depth-capped |
| **Trades vs. book** | **No local trade cleaning** — the Engine does not apply trades to the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): IEX has a similar program, in which hidden retail liquidity provider orders fill retail orders at the midpoint. We record no flag for their trades, so they reach Signals as ordinary trades |
| **Per-event updates** | **No** — `IEXG.TOPS` (`MBP-1` + `Trades`) emits top-of-book changes and prints only; non-BBO book events produce no updates. |
| **Same-event correlation** | In archive: **partial** (`flags` / `F_LAST` dropped; `sourceSequence` and `tsEventNs` archived on `Bbo` and `Trade` rows). Downstream (`MarketDataUpdate`): **no** (`sourceSequence` is not exposed; packets group by `tsRecvNs`). |
| **Venue time ⇒ distinct event** | **Yes** on `tsEventNs` (single IEX matching engine). |
| **Clock** | Replay on `tsRecvNs` (**Databento's gateway clock**, not our host); `tsEventNs` preserved; `supports_venue_time`: **no** |
| **Seeding & backfill** | Valid immediately (every book packet is a full top-1 image); **backfillable** via Databento historical API (delayed 10 min / next day `00:00 ET`) |
| **Simulation & trading** | **Signals only** — no queue model or order-entry adapter (simulation refuses orders on `IEXG.*`) |
| **Units** | Shares (base units; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart the unit after editing `instruments` |

::: warning Watch out
- **Historical-only on Databento live gateway:** effective February 1, 2025, Databento discontinued live `IEXG.TOPS` streaming (replacing it with `EQUS.MINI` for live top-of-book). Historical `IEXG.TOPS` data remains available via `databento_backfill` (delayed 10 minutes / next day `00:00 ET`).
- **Not simulatable for execution:** `IEXG.*` instruments drive signals in signal sampling and simulation, but `QueueModel::for_instrument` returns none, so the simulator refuses orders placed on IEX instruments.
- **Replay clock is Databento's gateway (`ts_recv`), not our host:** unlike every other WebSocket venue (which replays on local recorder receive time), `tsRecvNs` reflects arrival at Databento's gateway. Live runs still use the strategy's local receive time.
- **Unknown trade sides (`N`) are inferred:** some equity prints (such as hidden midpoint fills or unattributed reports) arrive with aggressor side `N`; raw `N` is archived, and live/replay infer buy/sell from the current BBO and fall back to the tick rule (comparing the print price to the previous trade).
:::

## How the Feed Works

### Instruments

`IEXG.TOPS` (IEX's Top of Book Quote Feed) uses its own namespace (`IEXG.DBMBP1.<symbol>`):

| Dataset | Schema (`DATABENTO_SCHEMA`) | Namespace | Book | Trades |
| --- | --- | --- | --- | --- |
| `IEXG.TOPS` | `mbp-1` *(default)* | `DBMBP1` | Market-by-Price top level (`MBP-1`, best bid/ask) on IEX TOPS (Top of Book Quote Feed) | IEX TOPS prints (publisher 38) |

Other DBN schemas (`TBBO`, `BBO`, `OHLCV`, `Imbalance`, `Statistics`, `Status`) are not recorded. Databento does not carry IEX DEEP (Depth of Book) or any L2/L3 depth schema (`MBP-10`, `MBO`) for IEX; `MBP-1` is the most granular book schema available on `IEXG.TOPS`.

- **Native ID:** `raw_symbol`, trimmed and uppercase (e.g. `{"raw_symbol": "SPY"}`). `IEXG.TOPS` uses the Nasdaq symbology convention (for example `BRK.B`).
- **Instrument ID:** `IEXG.<namespace>.<symbol>`, keeping only letters and digits in `<symbol>` (`BRK.B` on `IEXG.TOPS` → `IEXG.DBMBP1.BRKB`). Split on the first dot only (`DBMBP1.BRKB`). Defined in `crates/venues/src/databento.rs`.
- **No pre-start symbol lookup:** Databento's only symbol lookup is its keyed historical API. A backfill's historical requests refuse an unknown symbol themselves; if run live, the recorder exits with an error if the gateway rejects a symbol or fails to send a symbol mapping within 60 s.
- **Market definitions:** each segment header embeds instrument, raw symbol, dataset, kind, base, and quote under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Level/BBO subscription (`MBP-1`):** resolves to `SourceExchange::Other("IEXG")`. Paired with `Trades`, every book message is a full top-1 `BookSnapshot`, so the feed is complete on the first book packet.
- **Engine handling:** `Other("IEXG")` is neither capped by `max_book_depth_bps` nor adjusted for trades. See [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps) and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Trades and book alignment

- **One trade per message:** from `Trades`.
- **Publishers:** `IEXG.TOPS` has a single publisher (publisher 38, IEX TOPS), so `trade_publishers` is empty in `crates/venues/src/databento.rs` and the instrument carries every trade.
- **Side inference:** prints with side `N` (unattributed or hidden executions) are archived raw; live and replay infer `Buy`/`Sell` from the current BBO, falling back to the tick rule (whether the print price moved up or down from the prior trade). Prints without positive price and size are dropped (`level_events::is_print`); see [Trades](../../architecture/venue-book-messages.md#trades).

### Clock and latency

- **Replay clock:** `tsRecvNs` (Databento's gateway receive time `ts_recv`), with matching-engine `tsEventNs` preserved. See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **Live clock:** strategy receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).

## Gaps and Validity

- **Seeding:** `MBP-1` needs no seeding — every book packet is a full top-1 image, so a Feed is complete from the first book packet; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Backfill:** historical windows can be backfilled from Databento's historical API (see [Backfill](#backfill)).
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The simulator
has no queue model for this feed. Recorded order priority alone does not enable
simulated fills. The feed can still drive Signals in strategy simulation.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `databento_recorder` (`crates/market_data/src/databento.rs`). Because Databento discontinued live `IEXG.TOPS` streaming on 2025-02-01, `IEXG.TOPS` is intended for historical backfill (`databento_backfill`) rather than a live production recorder unit unless live access is available.
- **`production-services.json` recorder entry** (if live access is available):

  ```json
  {
    "name": "iexg-mbp1",
    "binary": "databento_recorder",
    "extra_env": {
      "DATABENTO_DATASET": "IEXG.TOPS",
      "DATABENTO_SCHEMA": "mbp-1"
    },
    "instruments": [
      { "raw_symbol": "SPY" },
      { "raw_symbol": "QQQ" }
    ]
  }
  ```

  `DATABENTO_SCHEMA` may be omitted (defaults to `"mbp-1"`). For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart the unit after editing `instruments`.

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `DATABENTO_API_KEY` | Yes | *(none)* | Set in `/etc/monte/monte.env` (never in `extra_env`) |
  | `DATABENTO_DATASET` | Yes | *(none)* | `IEXG.TOPS` |
  | `DATABENTO_SCHEMA` | No | `mbp-1` | `mbp-1` (only supported schema for `IEXG.TOPS`) |
  | `DATABENTO_HISTORICAL_URL` | No | `https://hist.databento.com` | Historical API endpoint for `databento_backfill` |

### Output

```text
MARKET_DATA_ROOT/
  iexg/
    dbmbp1/
      events/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Locks & live bus:** each subscription locks only its own namespace directory, so `iexg/dbmbp1` sits cleanly beside other Databento subscriptions. The live bus source is `IEXG`, with namespaced symbols (`DBMBP1.SPY`).
- **Schemas:** all Databento subscriptions share [databento_market_event.avsc](../../../crates/market_data/schemas/databento_market_event.avsc) (union branches `Bbo`, `Trade`, `Book`, `Mbo`, each keeping `publisherId`).

### Backfill

`databento_backfill` (`monte-market-data-backfill`) backfills `[WRITE_START_NS, WRITE_END_NS)` for the symbols in `MARKET_DATA_RECORDED_INSTRUMENTS` from `DATABENTO_HISTORICAL_URL` into the exact same segment layout as live recording. See [Data Backfill — Databento](../../operations/data-backfill/README.md#databento) for `backfill.py --exchange iexg` usage and the stage/verify/promote workflow.
