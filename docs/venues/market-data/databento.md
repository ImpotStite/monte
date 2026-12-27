# Databento Blended Markets (`EQUS.MINI`)

Databento's blended US equities feed (`EQUS.MINI`), recorded under venue ID `DB` (Market-by-Price top-of-book `MBP-1` plus `Trades`). Because US equities trade across roughly 16 separate lit venues rather than a single order book, `EQUS.MINI` blends top-of-book quotes and prints across a subset of smaller licensed venues into one feed. It excludes Nasdaq and NYSE, so it is a partial composite rather than the full National Best Bid and Offer (NBBO / SIP) — for major single-venue books recorded via Databento, see [NASDAQ](nasdaq.md) (`XNAS.BASIC`, `XNAS.ITCH`), [NYSE](nyse.md) (`XNYS.PILLAR`), [NYSE Arca](arca.md) (`ARCX.PILLAR`), [Cboe BZX (BATS)](bats.md) (`BATS.PITCH`), [Cboe EDGX](edgx.md) (`EDGX.PITCH`), and [IEX](iex.md) (`IEXG.TOPS`).

| | |
| --- | --- |
| **Products & IDs** | US equities, namespaced under `DB.EQUSM.<symbol>` (e.g. `DB.EQUSM.SPY`) |
| **Book** | Top-of-book (`MBP-1`), composite of smaller licensed venues (not Nasdaq or NYSE); not depth-capped |
| **Trades vs. book** | **No local trade cleaning** — the Engine does not apply trades to the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): the feed blends several exchanges, some of which have RPI orders. We record no flag for their trades, so they reach Signals as ordinary trades |
| **Per-event updates** | **No** — `EQUS.MINI` (`MBP-1` + `Trades`) is a multi-venue composite of top-of-book changes and anonymized prints across smaller US equity venues; non-BBO events are omitted. |
| **Same-event correlation** | **No** — `flags` / `F_LAST` is dropped, `sourceSequence` is not exposed downstream (packets group by `tsRecvNs`), and constituent venues are anonymized so even equal `tsEventNs` can come from different venues. |
| **Venue time ⇒ distinct event** | **Yes** on `tsEventNs` (one atomic event on a constituent venue carries one `ts_event`), though `tsEventNs` is **not** monotonic across the blended stream due to cross-venue clock/latency differences. |
| **Clock** | Replay on `tsRecvNs` (**Databento's gateway clock**, not our host); `tsEventNs` preserved; `supports_venue_time`: **no** |
| **Seeding & backfill** | Valid immediately (every book packet is a full top-1 image); **backfillable** via Databento historical API |
| **Simulation & trading** | **Signals only** — no queue model or order-entry adapter (simulation refuses orders on `DB.*`) |
| **Units** | Shares (base units; no `instrument-metadata.json` entry needed; contract-sized futures/options datasets like `GLBX.MDP3` are refused) |
| **Config hot-reload** | No — restart the unit after editing `instruments` |

::: warning Watch out
- **Not simulatable for execution:** `DB.*` instruments drive signals in signal sampling and simulation, but `QueueModel::for_instrument` returns none, so the simulator refuses orders placed on Databento blended instruments.
- **Replay clock is Databento's gateway (`ts_recv`), not our host:** unlike every other WebSocket venue (which replays on local recorder receive time), `tsRecvNs` reflects arrival at Databento's gateway. Live runs still use the strategy's local receive time.
- **Unknown trade sides (`N`) are inferred:** some equity prints (such as hidden midpoint fills or unattributed reports) arrive with aggressor side `N`; raw `N` is archived, and live/replay infer buy/sell from the current BBO and fall back to the tick rule (comparing the print price to the previous trade).
- **No session starts Sunday `09:30`–Monday `06:00 UTC`:** Databento's gateway maps no `EQUS.MINI` symbol around its Sunday `10:30 UTC` restart, so the recorder waits until Monday `06:00 UTC` before connecting.
:::

## How the Feed Works

### Instruments

Each `(dataset, schema)` subscription is its own namespace, so `EQUS.MINI` instruments (`DB.EQUSM.*`) stay separate from single-venue subscriptions (`XNAS.DBCMBP1.*`, `XNAS.DBMBP10.*`, `XNAS.DBMBO.*`, `ARCX.DBMBP10.*`, `ARCX.DBMBO.*`, `BATS.DBMBP10.*`, `BATS.DBMBO.*`, `XNYS.DBMBP10.*`, `XNYS.DBMBO.*`, `IEXG.DBMBP1.*`, `EDGX.DBMBP10.*`, `EDGX.DBMBO.*`):

| Dataset | Schema (`DATABENTO_SCHEMA`) | Namespace | Book | Trades |
| --- | --- | --- | --- | --- |
| `EQUS.MINI` | `mbp-1` *(default)* | `EQUSM` | Market-by-Price top level (`MBP-1`, best bid/ask), composite of the smaller venues licensed for it; not Nasdaq or NYSE | Its venues' prints, anonymized |

Other DBN schemas (`OHLCV`, `TBBO`, `BBO`, `Imbalance`, `Statistics`, `Status`) are not recorded.

- **Native ID:** `raw_symbol`, trimmed and uppercase (e.g. `{"raw_symbol": "SPY"}`).
- **Instrument ID:** `DB.<namespace>.<symbol>`, keeping only letters and digits in `<symbol>` (`BRK.B` in `EQUS.MINI` → `DB.EQUSM.BRKB`). Split on the first dot only (`EQUSM.BRKB`). Defined in `crates/venues/src/databento.rs`.
- **US equities only:** `DATASETS` (`crates/venues/src/databento.rs`) is restricted to US equity datasets whose sizes are shares (base units); futures and options datasets (e.g. `GLBX.MDP3`) are contract-sized (each contract represents a fixed bundle of underlying units — such as 100 shares or a dollar multiple of an index — rather than 1 unit) and refused until multipliers are wired in.
- **No pre-start symbol lookup:** Databento's only symbol lookup is its keyed historical API, so the live recorder exits with an error if the gateway rejects a symbol or fails to send a symbol mapping for every configured symbol within 60 s. A backfill's historical requests refuse an unknown symbol themselves.
- **Market definitions:** each segment header embeds instrument, raw symbol, dataset, kind, base, and quote under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).
- **Renamed:** Databento markets were first recorded as `DATABENTO.<symbol>`, all from `EQUS.MINI`. Unlike Kuru's rename, the archive was rewritten to the new names, so nothing persisted keeps the old one.

### Book

- **Level/BBO subscription (`MBP-1`):** resolves to `SourceExchange::Other("DB")`. Paired with `Trades`, every book message is a full top-1 `BookSnapshot`, so the feed is complete on the first book packet.
- **Engine handling:** `Other("DB")` is neither capped by `max_book_depth_bps` nor adjusted for trades. See [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps) and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Trades and book alignment

- **One trade per message:** from `Trades`.
- **Publishers:** `EQUS.MINI` carries prints from every publisher in its dataset (`trade_publishers` is empty in `crates/venues/src/databento.rs`).
- **Side inference:** prints with side `N` (unattributed or hidden executions) are archived raw; live and replay infer `Buy`/`Sell` from the current BBO, falling back to the tick rule (whether the print price moved up or down from the prior trade). Prints without positive price and size are dropped (`level_events::is_print`); see [Trades](../../architecture/venue-book-messages.md#trades).

### Clock and latency

- **Replay clock:** `tsRecvNs` (Databento's gateway receive time `ts_recv`), with matching-engine `tsEventNs` preserved. See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **Live clock:** strategy receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).

## Gaps and Validity

- **Seeding:** `MBP-1` needs no seeding — every book packet is a full top-1 image, so a live Feed is complete within milliseconds; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Sunday maintenance window:** no `EQUS.MINI` session starts from Sunday `09:30` to Monday `06:00 UTC`. Databento's gateway maps no `EQUS.MINI` symbol for a session started then (around its Sunday `10:30 UTC` restart), so the recorder waits for Monday `06:00 UTC` before connecting. US equities do not trade in that window; a session already open when it begins records on until the restart ends it.
- **Backfill fills gaps:** any recorder downtime can be backfilled from Databento's historical API (see [Backfill](#backfill)).
- **Unresolved symbols:** the live recorder exits with an error if any configured symbol fails to map within 60 s.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The blended
EQUS.MINI feed shows only the best level and has no queue model. The feed can still
drive Signals in strategy simulation.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `databento_recorder` (`crates/market_data/src/databento.rs`). Each unit records one `(dataset, schema)` pair on its own live session; `services.py validate` requires `DATABENTO_DATASET` in `extra_env` and rejects duplicate `(dataset, schema)` units.
- **`production-services.json` recorder entry** (example for `EQUS.MINI`):

  ```json
  {
    "name": "databento-equsm",
    "binary": "databento_recorder",
    "extra_env": {
      "DATABENTO_DATASET": "EQUS.MINI"
    },
    "instruments": [
      { "raw_symbol": "SPY" },
      { "raw_symbol": "QQQ" }
    ]
  }
  ```

  For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart the unit after editing `instruments`.

- **Environment variables:**

  | Variable | Required | Default | Notes |
  | --- | --- | --- | --- |
  | `DATABENTO_API_KEY` | Yes | *(none)* | Set in `/etc/monte/monte.env` (never in `extra_env`) |
  | `DATABENTO_DATASET` | Yes *(in `extra_env`)* | `EQUS.MINI` | Must be a US equity dataset in `DATASETS`; required in `extra_env` by `services.py validate` |
  | `DATABENTO_SCHEMA` | No | `mbp-1` | `mbp-1` (only supported schema for `EQUS.MINI`) |
  | `DATABENTO_HISTORICAL_URL` | No | `https://hist.databento.com` | Historical API endpoint for `databento_backfill` |

### Output

```text
MARKET_DATA_ROOT/
  db/
    equsm/
      events/<raw_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Locks & live bus:** each subscription locks only its own namespace directory, so `db/equsm` records side by side with single-exchange subscriptions (`xnas/dbcmbp1`, `xnas/dbmbp10`, `xnas/dbmbo`, `arcx/dbmbp10`, `arcx/dbmbo`, `bats/dbmbp10`, `bats/dbmbo`, `xnys/dbmbp10`, `xnys/dbmbo`, `iexg/dbmbp1`, `edgx/dbmbp10`, `edgx/dbmbo`). The live bus source is `DB`, with namespaced symbols (`EQUSM.SPY`).
- **Schemas:** all Databento subscriptions share [databento_market_event.avsc](../../../crates/market_data/schemas/databento_market_event.avsc) (union branches `Bbo`, `Trade`, `Book`, `Mbo`, each keeping `publisherId`).

### Backfill

`databento_backfill` (`monte-market-data-backfill`) backfills `[WRITE_START_NS, WRITE_END_NS)` for the symbols in `MARKET_DATA_RECORDED_INSTRUMENTS` from `DATABENTO_HISTORICAL_URL` into the exact same segment layout as live recording. See [Data Backfill — Databento](../../operations/data-backfill/README.md#databento) for `backfill.py` usage and the stage/verify/promote workflow.
