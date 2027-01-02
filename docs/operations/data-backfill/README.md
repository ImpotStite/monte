# Data Backfill

- **A backfill writes the same segments a recorder would,** so replay,
  signal sampling, and simulation read it like live recording.
- **Live-only venues without a historical backfill source** (ATLAS, Based,
  Extended, Gum, HelloTrade, PENDLELOB, QFEX, Travix) cannot be backfilled directly. The
  PENDLELOB recorder only [recovers missed trades](../../venues/market-data/pendle-lob.md#trades-missed-during-a-restart)
  at startup. The 13
  Tardis-covered crypto venues (Binance, Bitget, Bybit, CDC, Coinbase, Gate,
  Hyperliquid, Kraken, KuCoin, Lighter, OKX, Polymarket, Upbit) cannot be
  backfilled directly into live colos (`fal`/`tok`), but can be backfilled into
  colo `trds` via `--exchange tardis`.
- **On-chain backfills run by block; Databento, Pyth Pro, Tardis, Bullet, and CryptoHFTData by timestamp.**
  `backfill.py` covers Databento, Pyth Pro, Tardis, Bullet, CryptoHFTData, and Kuru; KURU2,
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
- [CryptoHFTData](#cryptohftdata)
- [Perpetual Funding](#perpetual-funding)
- [References](#references)

## Entry Points

| Task | Entry point |
| --- | --- |
| Backfill Databento, Pyth Pro, Tardis, CryptoHFTData, or Kuru | `scripts/market_data/backfill.py` |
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
| CryptoHFTData | `{"instruments": [{"exchange": "aster_futures", "symbol": "BTCUSDT"}]}` |

- **No recorder reads a market config**, so `backfill.py` takes none.
- **`backfill.py` passes its own environment through** to the recorder, so
  set the variable there.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and recording output.
5. Promote the verified files into `MARKET_DATA_ROOT`.
6. Update metadata and upload the finalized files.

`backfill.py` supervises staging, finalization, and promotion. Run its `plan`
command to inspect paths before `run`.

With `--remote`, `run` uploads only the segments it wrote and adds them to each
day's remote manifest, the list of segments that downloads read:

- **An overlap stops the run.** If the manifest already lists a segment covering
  part of the same time range under another file name, nothing is promoted or
  uploaded. For example, 10:30-11:30 is refused when 10:00-11:00 is listed.
  `--overwrite` does not change this.
- **If an upload fails partway, delete that run's staging directory,** then run
  the same window again with `--overwrite`. The directory is the parent of
  `staging_market_data_root` in the `plan` output. The writer refuses to replace
  the finished files in it, and `--overwrite` applies only to promotion. A later
  backfill of another window does not upload the missing segments.
- **Upload to one market and day from one host at a time.** If two hosts write
  the same manifest at the same moment, one host's segments can be left out.

## Venue Summary

| Venue | Entry point | Range given by | Book seed for a bounded run | Repair procedures |
| --- | --- | --- | --- | --- |
| Bullet (UTC days from 2026-12-14) | `backfill.py --exchange bullet` | Timestamps | An archive snapshot from up to 1 hour before `WRITE_START_NS` | None |
| Crystal | `crystal_recorder` with `END_BLOCK` | Blocks | Chain walk at `START_BLOCK - 1` | None |
| Databento | `backfill.py --exchange db\|xnas\|arcx\|bats\|xnys\|iexg\|edgx` | Timestamps | None for `mbp-1`/`cmbp-1`/`mbp-10`; most recent `20:30 America/New_York` (or `DATABENTO_MBO_SEED_START_NS`) for `mbo` | None |
| Pyth Pro | `backfill.py --exchange pyth` | Timestamps | None: every fresh quote is a full image | None |
| Tardis (13 crypto venues, colo `trds`) | `backfill.py --exchange tardis` | Timestamps | Streams `incremental_book_L2` from `00:00 UTC` and writes a seed snapshot at `WRITE_START_NS` + 1-minute periodic snapshots | None |
| CryptoHFTData (Aster USD-M, colo `chft`) | `backfill.py --exchange cryptohftdata` | Timestamps | Streams hourly `orderbook` Parquet from the start of the opening hour, writes a seed snapshot at `WRITE_START_NS` + 1-minute periodic snapshots | None |
| Kuru (retired) | `backfill.py --exchange kuru` | Blocks | See the storage contract in [the market data spec](../../venues/market-data/kuru.md) | None |

- **Kuru (the first protocol) is retired:** nothing records or trades it, and
  KURU2 replaced it on the same markets. Its row and
  [fixture example](fixtures.md#kuru-fixture-example-retired-venue) stay
  because the checked-in Kuru fixtures still reproduce from them.
- **Other on-chain venues**, such as KURU2, backfill by running their recorder
  with `END_BLOCK` (or `END_CHECKPOINT` for Aftermath Perps).
- **Live-only colos (`fal`/`tok`)** cannot be backfilled directly (and ATLAS,
  Based, Extended, Gum, HelloTrade, PENDLELOB, QFEX, Travix have no external backfill source).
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

## CryptoHFTData

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** CryptoHFTData hourly Parquet files (`orderbook` and `trades`) for
  Aster USD-M perpetuals (available from midday UTC on September 29, 2025),
  written in Monte's existing Aster archive format (`aster_market_event.avsc`)
  under `{MARKET_DATA_ROOT}/aster/events/<SYMBOL>/` with `data_source = cryptohftdata`
  in each segment header and 1-minute periodic book images. Store in a separate
  archive (suggested colo `chft`) and never mix with live recordings. Automatic
  replay fallback is not supported. See [CryptoHFTData](../../venues/market-data/cryptohftdata.md).
- **License:** personal and internal company use only; redistribution is
  prohibited ([terms](https://www.cryptohftdata.com/terms)). Each user downloads
  their own files.
- **Recorded instruments entry shape:** `{"instruments": [{"exchange": "aster_futures", "symbol": "BTCUSDT"}]}`.

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=/path/to/cryptohftdata-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange cryptohftdata \
  --start 2026-12-23T03:00:00Z \
  --end 2026-12-23T04:00:00Z \
  --market-data-root /data/market_data/chft \
  --segment-seconds 900
```

## Perpetual Funding

Set `include_funding=True` on `StrategySimulation` or `StrategySimulationBatch`
to replay funding for simulated perpetuals and nonzero perpetual starting
positions, including static hedges. Each case uses its own starting positions
when supplied, even an empty map. Spot markets and feeds used only as
references incur no funding. An unsupported perpetual fails preflight when
funding is enabled. Leave funding off to reproduce earlier simulations.

At each settlement in `[start_ns, end_ns)`, after packets, clock ticks and
responses delivered by that timestamp, each case applies the following cash flow
to its own position. On venue time this includes fills executed by settlement
even if their responses are still in flight. Response latency still delays
when the strategy sees those fills. On receive time the position follows
delivered fills.

```text
payment = -signed_position * reference_price * funding_rate
```

The reference price is the venue's historical mark when supplied. Otherwise
we approximate it with the latest valid strategy PnL mark for the instrument.
For example, Hyperliquid settles using an oracle price, so the resulting
payment can differ from the actual charge. A nonzero payment requiring a
missing or invalid mark fails the run. Simultaneous settlements lead to one
drawdown check, even between packets. The summary's `funding_quote` is signed
and already included in `pnl`. Funding does not change positions or fill fees.

### Collection

Register `univ` in the control repo's `deploy/colos.csv` and set
`"colo": "univ"` and `"funding_sync": true` in one designated host's
`deploy/hosts/<host>/production-services.json`. Generate and deploy the host
with the usual spool, segment index and upload settings.

When adding a venue such as HelloTrade, deploy the updated collector and its
timer on `univ` first. Then regenerate and deploy the catalog upload job on
each recorder host. An older collector rejects the entire registration list
if any host publishes a venue it does not recognize.

All hosts must use the same archive remote. The recorder hosts need write
access to their own
`univ/funding-registrations/v1/<colo>-<hostname>.json` object. The collector
needs list and read access there.

At each catalog upload the host reads the installed instrument files for
its configured units and publishes just venue and native ID pairs. A failed
publication logs an error and retries at the next upload. When retiring or
renaming a host, remove its old registration object after its last upload.

`monte-funding-sync.timer` runs at 20 minutes past every UTC hour for all
venues. This gives HelloTrade time to refresh its 15-minute cache before
the collector checks for the latest settlement. Each run downloads and
combines the host lists before starting the collector. A missing registry,
failed download or invalid list fails that run. The next run retries.
After a recorder publishes a new perpetual, the next sync backfills its
available history without a collector deployment. Removing the last registration
stops collection and retains archived history.

For immediate collection, start `monte-catalog-upload.service` on the changed
recorder host and then `monte-funding-sync.service` on the collector.

If a backfill is already in object storage, seed this host with the existing
closed segments before starting collection. This preserves their checksums.
The first run pages through all available history. Subsequent runs catch up,
and the first successful run each UTC day checks for missing days. Failed
markets are retried on the next run. The collector reads public settlement
history, preserving the reported timestamp and rate. Download time plays
no part in replay.

Each market directory under `/data/market_data/univ` uses the following
path and native ID. Numeric IDs come from the recorder configuration.

| Venue | Directory | Rate used |
| --- | --- | --- |
| Aftermath | `afperps/funding/<clearing_house_id>` | Per-period change in the cumulative funding index, in USD per base unit. The price multiplier is one. Different long and short rates fail collection. |
| Atlas | `atlas/perp/funding/<market_id>` | Completed session basis points divided by 10,000 |
| Based | `based/perp/funding/<symbol>` | Settled rate |
| Binance USD-M | `binance/usdm/funding/<symbol>` | Settled rate. A stock perpetual pays a dividend as an extra settlement within about a second of the regular one, and replay applies both. A second settlement is accepted only if it is within 10 s of the first and has a different rate. Any other in the same hour fails collection. When a rate looks overdue, the collector also checks the interval Binance lists, because a market can slow from hourly to 8 h funding. |
| Bitget | `bitget/perp/funding/<symbol>` | USDT futures history |
| Bybit linear | `bybit/linear/funding/<symbol>` | Linear funding history |
| Crypto.com | `cdc/funding/<instrument_name>` | Hourly `funding_hist` valuation |
| Extended | `extended/perp/funding/<market>` | Settled rate |
| Gate | `gate/perp/funding/<symbol>` | USDT futures history |
| HelloTrade | `hellotrade/funding/<native_id>` | Settled rate and mark price from [market funding history](https://docs.hello.trade/developer-tools/rest-api/public-endpoints#get-api-historic-funding-rates) |
| Hyperliquid | `hyperliquid/funding/<coin>` | Per-coin history including builder-deployed perpetuals |
| Kalshi | `kalshi/perp/funding/<ticker>` | Margin funding history, with the replay mark because the reported price is per contract |
| KuCoin | `kucoin/perp/funding/<symbol>` | Linear contract history |
| Lighter | `lighter/perp/funding/<market_index>` | Hourly percentage divided by 100, positive when longs pay. A positive per-unit payment divided by the unsigned rate supplies the reference price. When the payment rounds to zero, use the replay mark. |
| OKX | `okx/swap/funding/<inst_id>` | Realized swap rate |
| QFEX | `qfex/funding/<symbol>` | Hourly historical buckets, subject to the coverage limitation below |
| Travix | `travix/funding/<symbol>` | Hourly settlement rate and oracle price |

For HelloTrade, use `--instrument HELLOTRADE.BTCUSDCP` or
`--venue HELLOTRADE --native BTC`. The collector looks up the numeric market
ID and reads 30 days at a time. For a delisted market, add
`--hellotrade-segment /path/to/segment.avro` to the backfill command. Choose
a HelloTrade recording of the same instrument from the period you want to
replay. The collector reads the numeric ID from the segment's
`market_definition` header and skips the live listing. A missing header or
mismatched instrument fails the backfill.

Aftermath uses the public market funding history in `univ`. Its separate on-chain
recorder stream contains cumulative indices and account settlements and
cannot be substituted for these files.

Sparse settlements use one daily Avro segment
per instrument at `YYYY/MM/DD/<start_ns>_<end_ns>.avro`. The current day's
`<start_ns>.avro` is replaced atomically and readable locally through the last
query. Each hourly run also publishes a rolling copy of each verified open
segment to `univ/funding-open/v1/<instrument>.avro`. Grant the collector write
access to this prefix and researchers read access. Local and remote Python
simulations fetch just the requested instruments for today into
`<funding_root>/.funding-open/`. Replay checks the instrument, coverage and
row count and fails if a snapshot ends before the requested window. For
example, a sync through 10:20 UTC cannot support replay through 10:30 yet.

Closed days enter the segment spool and become available remotely after
upload and manifest export. Finalized files always take precedence. Rolling
copies stay outside the spool and catalog.

To backfill an individual instrument, including an unregistered one, run
the following from the checkout with the release binary built. Use
`--venue HYPERLIQUID --native xyz:ANT` in place of `--instrument` for a
builder-dex coin. The same `--venue` and `--native` form works for every row
in the table, for example `--venue LIGHTER --native 1` or
`--venue OKX --native BTC-USDT-SWAP`. The range expands to whole UTC days, capped at query time.

```bash
MARKET_DATA_ROOT=/data/market_data/univ \
MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool \
target/release/funding_sync --instrument BINANCE.BTCUSDTP \
  --start-ns 1735689600000000000 --end-ns 1735776000000000000
```

For a private local archive, set `MARKET_DATA_SEGMENT_SPOOL=none`.

### Collection health

The independent `monte-funding-health.timer` checks coverage at 35 minutes
past each UTC hour, even when the sync timer stops. To inspect the result
on the collector host, run the following commands.

```bash
PYTHONPATH=src python3 -m monte.deployment.funding check
journalctl -u monte-funding-sync.service -u monte-funding-health.service -p err
```

The check reads `/var/lib/monte-funding-sync/status.json` and exits nonzero
if a run failed, a report is missing or two hours behind, today's coverage
is incomplete, or a gap has remained unresolved for 24 hours. Registry,
collection, snapshot upload and current coverage failures also fail the
systemd job. A gap appears in the journal at error priority once it has been
open for 24 hours. It stops failing the check when the day is a week old,
because some venues have permanent history gaps. A gap first found when its
day is six or more days old therefore never fails the check.

Each sync run logs how many days at least a week old are still withheld.
That line is below error priority, so the `journalctl` command above hides
it. The status file lists every withheld day until reconciliation clears it
or the market is deregistered. Inspect the file after a collector outage of
several days or a new registration, and before retrying a backfill.

### Coverage

Several APIs return only a rolling history. The collector keeps archived
days after the exchange stops serving them. When a rolling history starts
partway through a UTC day, the initial day may be withheld.

[QFEX history](https://docs.qfex.com/api-reference/rest/2026-10-29/market-data/funding-historic)
can carry a previous rate forward through missing hours. It also rounds
rates, so real ones often repeat. When a nonzero rate repeats, the collector
requests that hour alone. QFEX then returns nothing if it has no rate for the
hour, and the collector withholds the day. A run of zero rates has no cash
flow, so missing hours within one are not detected.

The collector withholds days with missing or overdue settlements. For Kalshi
it uses the market asset class. Crypto settles every eight hours and other
known asset classes settle daily, with an hour of tolerance for US clock
changes. The collector checks for overdue settlements at the same minute
on the US Eastern clock, including when daylight saving starts or ends.
Missing or unknown asset classes block publication for that market.

For Binance the collector takes the published history as complete, whatever the
intervals between settlements. Binance adds hourly settlements before a stock
perpetual's dividend and occasionally skips a regular one. A finished day is
archived once a later settlement is published. The current day is withheld only
while a settlement is overdue, judged by the longest interval in the past day.
A settlement Binance adds after a day is archived is not collected.

For other venues the collector checks observed settlement intervals, allowing
changes between one, two, four and eight hours. When the last interval
lengthens, the collector withholds the affected days until another settlement
can confirm a cadence change. The scheduled job
continues with the remaining days and retries gaps daily.
An explicit backfill reports an error for incomplete days. A sustained
change in cadence can resemble missing rows, so this check cannot prove
the historical schedule was complete. Each header stores the queried
interval and row count independently of the events. A covered window with
zero settlements is valid.

After midnight UTC, only a finalized file can cover the previous day.
A cached rolling copy cannot substitute for a withheld or missing day.
Simulations use an explicit `funding_root`, then `MONTE_FUNDING_ROOT`, then
the sibling `univ` tree.
The Python wrapper can fetch missing partitions via the configured object
store (`MARKET_DATA_RCLONE_REMOTE`, `MONTE_RCLONE_REMOTE` or S3 settings).
Remote research prefetch includes `univ`. The Rust CLI reads local files.
Uncovered intervals fail before replay, with the instrument, range and
backfill command. Simulations never query venue APIs.

## References

- [Live recording setup](../recorder-setup/README.md): recorder settings and the
  finalizer and repair tools.
- [Market data storage spec](../../reference/market-data-spec/README.md): on-chain
  recorder storage contracts.
- [Live deployment design](../../architecture/live-deployment-design.md#historical-jobs):
  how backfills fit the archive lifecycle.
