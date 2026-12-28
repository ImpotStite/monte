# CryptoHFTData Backfill (Aster)

Use [CryptoHFTData](https://www.cryptohftdata.com/) to download free historical
Aster USD-M perpetual futures market data (available from midday UTC on
September 29, 2025) and replay it through Monte's existing Aster reader.

`cryptohftdata_backfill` writes Monte's standard Aster archive format
([`aster_market_event.avsc`](../../../crates/market_data/schemas/aster_market_event.avsc))
into a **separate archive** (suggested colo name: `chft`, analogous to `trds`
for [Tardis](tardis.md)). Never mix CryptoHFTData files with live Aster
recordings. Automatic replay fallback (`fallback_colos`) is not supported for
CryptoHFTData; Monte's fallback path currently supports `trds` only.

::: warning License and redistribution
CryptoHFTData allows personal and internal company use only. Its
[Terms of Service](https://www.cryptohftdata.com/terms) forbid sharing,
republishing, or redistributing the data, with no exception for small samples.
Each user must download their own files; Monte provides only the importer.
Never commit CryptoHFTData files or excerpts to git, fixtures, docs, or PRs.
:::

## How CryptoHFTData Differs from Monte's Live Aster Recorder

Keep original receive timestamps as recorded — `cryptohftdata_backfill` does
not reorder or "correct" them, with one narrow monotonicity exception noted
below. Account for three differences when researching with CryptoHFTData
archives:

1. **Faster depth feed (`@depth@0ms` vs. `@depth@100ms`):** CryptoHFTData
   recorded Aster's `@depth@0ms` stream, whereas Monte's live Aster recorder
   subscribes to `@depth@100ms`. The reconstructed books agree at shared update
   IDs near the best price, but CryptoHFTData contains more intermediate updates
   between 100 ms ticks. Its snapshots are also shallower; see
   [Depth far from the price](#depth-far-from-the-price).
2. **Different recording location (Europe):** CryptoHFTData recorded Aster from
   Europe. Its receive timestamps (`receivedTimestampNs`) cannot be compared
   with a Tokyo recording; do not use CryptoHFTData archives for cross-venue
   lead–lag studies against recordings from another location.
3. **Trades and books arrived over separate connections:** By receive time, the
   book update arrived before the matching trade print in 3.4% to 4.6% of
   matched trades, compared with 0.1% by exchange timestamp. Monte's own
   recordings also show trades first on most but not all matches; see
   [Trades and book alignment](aster.md#trades-and-book-alignment). Do not read
   the arrival order as Aster's matching-engine behavior.

**Post-reconnect timestamp clamping:** After a collector reconnect, CryptoHFTData
occasionally writes the first depth update(s) following a new snapshot with a
`received_time` earlier than the snapshot's `received_time` (for example,
`197 ms` earlier at `01:18:14 UTC` on `2026-12-23`, occurring after 3 of 6
reconnects that day). `cryptohftdata_backfill` never writes a book update with a
`receivedTimestampNs` earlier than the snapshot it follows: it clamps those
updates' `receivedTimestampNs` to the snapshot's `receivedTimestampNs` and
reports the count as `clamped_book_updates`.

## Depth Far from the Price

The book is reliable near the current price, but can be missing levels far from
it. Be careful with Signals that add up size over many levels.

After each reconnect, CryptoHFTData starts from a snapshot of the best 500
levels per side. On 2026-12-23 that reached about 150 to 180 basis points
(hundredths of a percent) from the mid price on `BTCUSDT`. After that it records
updates at every price. A level that was outside the snapshot stays missing until
its size changes. The snapshot at the start of each hourly file doesn't add the
missing levels: in the `BTCUSDT` files checked, it was a copy of CryptoHFTData's
own book.

For example, suppose the snapshot reaches down to 46,300 and the price falls to
46,200. A bid placed at 46,250 before the snapshot, and unchanged since, is not in
the book.

The importer accepts this and keeps the book, because levels usually change as
the price gets close to them. It applies updates at any price, including beyond
the snapshot, and clears the book only if a side is empty or the best bid and ask
cross. It does not report when the price has left the snapshot's range.

One measurement supports this for `BTCUSDT`. Before the 20:41 UTC reconnect on
2026-12-23, the last reconnect snapshot reached only 45 basis points above the
mid price. Within 100 basis points, the book had 310 ask levels against 394 in the
new snapshot, but only 3% less total value. No reconnect that day happened while
the price was outside the range, so that case is not measured.

## Populate a `chft` Archive

Create a recorded-instruments JSON file naming each Aster USD-M perpetual to
import (`exchange` must be `"aster_futures"`):

```json
{"instruments": [{"exchange": "aster_futures", "symbol": "BTCUSDT"}]}
```

Run the standard [backfill workflow](../../operations/data-backfill/README.md#cryptohftdata)
into a dedicated archive root (for example `/data/market_data/chft`):

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=./cryptohftdata-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange cryptohftdata \
  --start 2026-12-23T03:00:00Z \
  --end 2026-12-23T04:00:00Z \
  --market-data-root /data/market_data/chft \
  --segment-seconds 900
```

Each finalized Avro segment is written to:

```text
MARKET_DATA_ROOT/   # e.g. /data/market_data/chft
  aster/
    events/<SYMBOL>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

Every segment header embeds `data_source = cryptohftdata` alongside the standard
Aster `market_definition` and `exchange = aster` headers so replay and catalog
tools identify the instrument without extra configuration.

## Gaps, Chain Checks, and Rate Limits

- **Missing files are not proof of a quiet hour:** CryptoHFTData can have
  missing hourly `orderbook` or `trades` files (HTTP 404). Every missing file is
  logged and counted in the summary. Check
  [CryptoHFTData Data Gaps and Corrections](https://www.cryptohftdata.com/docs/data-gaps-and-corrections)
  for known outages.
- **Visible book gaps & outage lookahead:** The importer looks ahead in the
  orderbook stream (including across hour boundaries within the requested
  window). Whenever a reconnect/chain-break snapshot, update gap, or missing
  hourly `orderbook` file follows, it emits an empty `Snapshot` invalidation row
  immediately after the last good update — before any 1-minute images during the
  silence — so an old book is never carried forward through an outage. The
  summary reports `outages` and `total_outage_ns`.
- **Update chain continuity:** The importer reuses Aster's `Book` and USD-M
  sequence checks (`pu == previous u`) within and across hour boundaries. A
  sequence break clears the book until the next `snapshot` reseeds it.
  Non-`MARKET` trades (such as liquidations or ADL) are dropped, matching
  `aster_recorder`.
- **Re-running into an existing archive:** Repeated runs produce identical
  segment filenames, decoded Avro metadata, and decoded records, but
  `apache_avro::Writer` serializes Avro header metadata from a `HashMap` whose
  key order can differ across processes. To import the same range again, first
  delete [that run's staging directory](../../operations/data-backfill/README.md),
  because the writer refuses to replace its finished files. Then pass
  `--overwrite` to `backfill.py run` to replace the segments in the archive.
- **Rate limits and caching:** Without an account, CryptoHFTData allows 60 file
  downloads per minute. `cryptohftdata_backfill` defaults to 50 requests/minute,
  honors `Retry-After` on HTTP 429, stops immediately on HTTP 403/418/451,
  validates each downloaded Parquet file in a temporary path before moving it
  into the local cache, and never logs or saves temporary signed redirect URLs.

## Simulation

Execution simulation is **not supported** for Aster on either receive time or
venue time. See [Aster Market Data — Simulation](aster.md#simulation).

## Configuration

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `MARKET_DATA_RECORDED_INSTRUMENTS` | Yes | *(none)* | Path to JSON listing `{"exchange": "aster_futures", "symbol": "..."}` entries |
| `MARKET_DATA_SEGMENT_SPOOL` | Yes | *(none)* | Segment spool path, or `none` for local/unregistered runs |
| `WRITE_START_NS` / `WRITE_END_NS` | Yes | *(none)* | Inclusive start and exclusive end in Unix epoch nanoseconds (set by `backfill.py`) |
| `SEGMENT_SECONDS` | No | `900` | UTC-aligned segment window in seconds |
| `AVRO_CODEC` | No | `zstandard` | `zstandard`, `deflate`, or `null` |
| `CRYPTOHFTDATA_API_URL` | No | `https://api.cryptohftdata.com/download` | Download endpoint (also accepts `file:///path` for local files) |
| `CRYPTOHFTDATA_CACHE_DIR` | No | `$XDG_CACHE_HOME/monte/cryptohftdata` | Directory for validated hourly Parquet cache |
| `CRYPTOHFTDATA_RATE_LIMIT_PER_MIN` | No | `50` | Must be `< 60` (unauthenticated API limit is 60/min) |
| `ASTER_REST_URL` | No | `https://fapi.asterdex.com` | Used to resolve Aster `exchangeInfo` market definitions |
| `CRYPTOHFTDATA_EXCHANGE_INFO_PATH` | No | *(none)* | Optional local `exchangeInfo` JSON file for offline runs |
