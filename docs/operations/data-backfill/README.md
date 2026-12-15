# Data Backfill

- **A backfill writes the same segments a recorder would,** so replay,
  signal sampling, and simulation read it like live recording.
- **Live-only venues without a historical backfill source** (ATLAS, Based,
  Extended, HelloTrade, QFEX, Travix) cannot be backfilled directly. The 13
  Tardis-covered crypto venues (Binance, Bitget, Bybit, CDC, Coinbase, Gate,
  Hyperliquid, Kraken, KuCoin, Lighter, OKX, Polymarket, Upbit) cannot be
  backfilled directly into live colos (`fal`/`tok`), but can be backfilled into
  colo `trds` via `--exchange tardis`.
- **On-chain backfills run by block; Databento, Pyth Pro, and Tardis by timestamp.**
  `backfill.py` covers Databento, Pyth Pro, Tardis, and Kuru; KURU2,
  Crystal, PENDLE, SLIPSTREAM, UNIV3, and UNIV4 run their recorder with `END_BLOCK`
  (and Aftermath Perps on Sui runs with `END_CHECKPOINT`).
- **Every run needs `MARKET_DATA_RECORDED_INSTRUMENTS`,** listing markets by
  native ID. There is no "all", and no recorder reads a market config.
- **Stage, verify, then promote.** Write to an isolated staging root, finalize
  and inspect, then promote into `MARKET_DATA_ROOT`; run `backfill.py plan`
  before `run`.
- **A bounded on-chain run needs a starting book** because block logs only
  record incremental diffs rather than full book state. Crystal walks
  the chain at `START_BLOCK - 1`; SLIPSTREAM, UNIV3, and UNIV4 read each pool's
  storage there, PENDLE reads `market.readState(router)` and `yt.pyIndexCurrent()`
  there (and Aftermath Perps walks its on-chain B+ tree on Sui). KURU2
  has no walkable on-chain book, so a bounded run must start at market
  deployment or seed from an archived book snapshot.

Read [Recording](../../architecture/recording.md) first. Fixtures:
[Fixture Data](fixtures.md). Crystal:
[Crystal](crystal.md).

## Contents

- [Entry Points](#entry-points)
- [Recorded Instruments](#recorded-instruments)
- [Common Flow](#common-flow)
- [Venue Summary](#venue-summary)
- [Databento](#databento)
- [Pyth Pro](#pyth-pro)
- [Tardis](#tardis)
- [References](#references)

## Entry Points

| Task | Entry point |
| --- | --- |
| Backfill Databento, Pyth Pro, Tardis, or Kuru | `scripts/market_data/backfill.py` |
| Backfill or record Crystal | `crystal_recorder`; see [Crystal](crystal.md) |
| Generate checked-in fixtures | `scripts/market_data/fixture.py` |
| Refresh the catalog | `scripts/market_data/catalog.py` |
| Sync data to object storage | `scripts/market_data/sync.py` |

- **Binaries** live under `crates/market_data_recorder/src/bin` and
  `crates/market_data_backfill/src/bin`.
- **`backfill.py` does not accept `--exchange crystal`**; Crystal uses its own
  recorder.

## Recorded Instruments

Every recorder, backfilling or not, requires
`MARKET_DATA_RECORDED_INSTRUMENTS`: the path of a JSON file listing the
markets to record, by native ID. There is no "all".

| Venue | Entry shape |
| --- | --- |
| Kuru, KURU2, Crystal | `{"instruments": [{"market_address": "0x..."}]}` |
| PENDLE | `{"instruments": [{"chain_id": 143, "market_address": "0x...", "kind": "both"}]}` |
| SLIPSTREAM | `{"instruments": [{"chain_id": 99901, "pool_address": "0x..."}]}` |
| Aftermath Perps | `{"instruments": [{"clearing_house_id": "0x..."}]}` |
| UNIV3 | `{"instruments": [{"chain_id": 143, "pool_address": "0x..."}]}` |
| UNIV4 | `{"instruments": [{"chain_id": 143, "pool_id": "0x...", "currency0": "0x...", "currency1": "0x...", "fee": 500, "tick_spacing": 10, "hooks": "0x..."}]}` |
| Databento | `{"instruments": [{"raw_symbol": "SPY"}]}` |
| Pyth Pro | `{"instruments": [{"pyth_lazer_id": 346}]}` |
| Tardis | `{"instruments": [{"exchange": "binance-futures", "symbol": "BTCUSDT"}]}` |

- **No recorder reads a market config**, so `backfill.py` takes none.
- **`backfill.py` passes its own environment through** to the recorder, so
  set the variable there.
- **`backpopulate_missing_kuru_data.py`** reads the same file to choose the
  markets it checks.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and recording output.
5. Promote the verified files into `MARKET_DATA_ROOT`.
6. Update metadata and upload the finalized files.

`backfill.py` supervises staging, finalization, and promotion. Run its `plan`
command to inspect paths before `run`.

## Venue Summary

| Venue | Entry point | Range given by | Book seed for a bounded run | Repair procedures |
| --- | --- | --- | --- | --- |
| Crystal | `crystal_recorder` with `END_BLOCK` | Blocks | Chain walk at `START_BLOCK - 1` | None |
| Databento | `backfill.py --exchange db\|xnas\|arcx\|bats\|xnys\|iexg\|edgx` | Timestamps | None for `mbp-1`/`cmbp-1`/`mbp-10`; most recent `20:30 America/New_York` (or `DATABENTO_MBO_SEED_START_NS`) for `mbo` | None |
| Pyth Pro | `backfill.py --exchange pyth` | Timestamps | None: every fresh quote is a full image | None |
| Tardis (13 crypto venues, colo `trds`) | `backfill.py --exchange tardis` | Timestamps | Streams `incremental_book_L2` from `00:00 UTC` and writes a seed snapshot at `WRITE_START_NS` + 1-minute periodic snapshots | None |
| Kuru (retired) | `backfill.py --exchange kuru` | Blocks | See the storage contract in [the market data spec](../../venues/market-data/kuru.md) | None |

- **Kuru (the first protocol) is retired:** nothing records or trades it, and
  KURU2 replaced it on the same markets. Its row and
  [fixture example](fixtures.md#kuru-fixture-example-retired-venue) stay
  because the checked-in Kuru fixtures still reproduce from them.
- **Other on-chain venues**, such as KURU2, backfill by running their recorder
  with `END_BLOCK` (or `END_CHECKPOINT` for Aftermath Perps).
- **Live-only colos (`fal`/`tok`)** cannot be backfilled directly (and ATLAS,
  Based, Extended, HelloTrade, QFEX, Travix have no external backfill source).
  For the 13 Tardis-covered crypto venues, backfill into `trds` (and for the 11
  venues with a known Tardis recording colo — all except Crypto.com and KuCoin —
  enable `fallback_colos=["trds"]` for replay gap filling). See
  [Live recording setup](../recorder-setup/README.md#which-venues-can-re-fetch).

## Databento

Databento offers two book-schema families: **MBP** (*Market-By-Price*, such as
`MBP-1`, `CMBP-1`, and `MBP-10`) delivers aggregated top-N price-level
snapshots that are self-contained at any start time, whereas **MBO**
(*Market-By-Order*) is an incremental per-order event log (add, modify, cancel,
fill). Because MBO carries diffs rather than snapshots, a bounded MBO backfill
must seed by replaying forward from the daily closed/pause window when the book
is empty before writing the requested range.

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** historical `MBP-1`, `CMBP-1`, or `MBP-10` plus `Trades` (or
  `MBO` alone, with 1-minute snapshots in `snapshots/`) for the raw symbols
  in the recorded instruments file. Same Avro schemas and `market_definition`
  header as live recording, then the shared finalize, promote, catalog, and
  upload flow.
- **Exchange, dataset, & schema:** pass `--exchange db` for `EQUS.MINI`, or
  `--exchange xnas` / `arcx` / `bats` / `xnys` / `iexg` / `edgx` for
  single-exchange feeds, paired with `DATABENTO_DATASET` (default `EQUS.MINI`)
  and optional `DATABENTO_SCHEMA` (`mbp-1`, `cmbp-1`, `mbp-10`, or `mbo`). It
  reads no market config.
- **`DATABENTO_MBO_SEED_START_NS`:** optional start of the MBO book-seeding
  window before `WRITE_START_NS` (defaults to the most recent
  `20:30 America/New_York` — `01:30 UTC` in EST, `00:30 UTC` in EDT — at or
  before `WRITE_START_NS`, inside the daily `20:00–21:00 ET` 23/5 pause for
  Nasdaq ITCH, NYSE Arca, and Cboe EDGX, the `20:00–02:30 ET` closed window
  for Cboe BZX, and the `16:00–06:30 ET` closed window for NYSE).
- **`DATABENTO_API_KEY`:** required.
- **`DATABENTO_BACKFILL_CHUNK_SECONDS`:** bounds one API request window.
- **`DATABENTO_BACKFILL_REQUEST_PAD_SECONDS`:** pads API requests; events are
  then filtered back to the exact requested `ts_recv` window.

```bash
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange db \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

## Pyth Pro

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** `GET /v1/{channel}/price/range` for the feed ids in the recorded
  instruments file, one minute at a time, into the same Avro schema and
  `market_definition` header as live recording. Minutes Pyth has no rows
  for are logged and counted. See [Pyth Pro](../../venues/market-data/pyth.md#backfill).
- **`PYTH_PRO_API_KEY`:** required, from the caller's environment; it is sent
  only as an `Authorization: Bearer` header.
- **`PYTH_PRO_CHANNEL`:** must be the channel the feed was recorded on
  (default `fixed_rate@200ms`). `backfill.py` passes the target root as
  `PYTH_PRO_ARCHIVE_ROOT`, and the backfill refuses a channel other than the
  one the feed's segments there were recorded on, and a feed whose instrument
  ID another archived feed already holds.

```bash
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange pyth \
  --start 2026-11-23T20:00:00Z \
  --end 2026-11-23T21:00:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

## Tardis

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** Tardis downloadable CSV datasets (`incremental_book_L2`, `trades`,
  and `book_ticker`) across all 13 supported crypto venues (Binance, Bitget,
  Bybit, Coinbase, Crypto.com, Gate.io, Hyperliquid, Kraken, KuCoin, Lighter,
  OKX, Polymarket, and Upbit), written to `{MARKET_DATA_ROOT}/tardis/<exchange>/events/<symbol>/`
  with 1-minute periodic snapshots and canonical `monte` instrument IDs in each
  segment's `market_definition` header. Store under dedicated colo `trds` so
  Tardis's collector clocks never mix with live `fal`/`tok` colos.
  See [Tardis.dev](../../venues/market-data/tardis.md).
- **`TARDIS_API_KEY`:** optional for free 1st-of-month UTC sample days; required
  for all other dates.
- **Recorded instruments entry shape:** `{"instruments": [{"exchange": "binance-futures", "symbol": "BTCUSDT"}]}`.

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=/path/to/tardis-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange tardis \
  --start 2026-12-01T00:00:00Z \
  --end 2026-12-01T01:00:00Z \
  --market-data-root /data/market_data/trds \
  --segment-seconds 900
```

## References

- [Live recording setup](../recorder-setup/README.md): recorder settings and the
  finalizer and repair tools.
- [Market data storage spec](../../reference/market-data-spec/README.md): on-chain
  recorder storage contracts.
- [Live deployment design](../../architecture/live-deployment-design.md#historical-jobs):
  how backfills fit the archive lifecycle.
