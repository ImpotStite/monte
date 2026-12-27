# Tardis.dev as a backup for replay

Use [Tardis.dev](https://tardis.dev/) when a recorder missed a segment or
you want to study an instrument before you started recording it. A **backfill**
downloads historical data into a separate archive, colo `trds`. **Fallback**
lets replay read that archive wherever your primary colo lacks coverage.

The instrument stays the same. For example, you still request `COINBASE.BTCUSD`
and use Coinbase's trade and book rules. The collector changes, so the time
at which replay sees a trade can change too. Keep the archives separate.
There is no live Tardis recorder or automatic failover during trading.

## Choose the archive

The examples below assume you call your Tokyo colo `tok`. If you use a
different name, use it for primary-only replay. For Tardis fallback, the
latency model currently recognizes only `tok` (Tokyo), `fal` (Falkenstein),
`nova` (Northern Virginia) and `lon` (London). Adding a custom name to
`deploy/colos.csv` alone won’t make it available for fallback.

| Goal | Research configuration |
| --- | --- |
| Reproduce what the Tokyo recorder saw | `colo="tok"` with fallback disabled (the default) |
| Keep Tokyo recordings wherever available and cover gaps | `colo="tok", fallback_colos=("trds",)` |
| Study Tardis history on its original collector clock | `colo="trds"` with fallback disabled |

Backfill supports **13 venues**. Fallback needs a known recording colo so
replay can estimate arrival times at the primary colo. **11 venues** qualify.
You can replay any of them into Falkenstein (`fal`). The model uses `fal`
only as a destination and assigns no Tardis recordings to it.

| Tardis recording colo used by replay | Venues |
| --- | --- |
| Tokyo (`tok`) | Binance, Bitget, Bybit, Gate, Hyperliquid, Lighter, OKX, Upbit |
| Northern Virginia (`nova`) | Coinbase |
| London (`lon`) | Kraken, Polymarket |
| Unknown (direct `trds` replay only) | Crypto.com (`CDC`), KuCoin |

## Enable fallback

For local signal sampling with both archives on disk, use this configuration
with `HistoricalResearchClient`.

```python
from monte.signal_sampling.historical_research import HistoricalResearchConfig

config = HistoricalResearchConfig(colo="tok", fallback_colos=("trds",))
```

With a remote archive configured, prefetch checks the primary catalog first
and fetches Tardis segments only for uncovered intervals. **Fallback reads
existing archives only.** If both archives lack coverage, use the backfill
command in the error to [populate `trds`](#populate-trds), then retry.

For direct Rust replay, set `MARKET_DATA_COLO=tok` and
`MARKET_DATA_FALLBACK_ROOT=/data/market_data/trds` alongside your primary
`MARKET_DATA_ROOT`. Set `MARKET_DATA_PROVENANCE_PATH` to save the source manifest.

### What counts as a gap?

Replay checks segment coverage separately for each instrument. Suppose the
Tokyo recorder missed one Coinbase segment but recorded Binance throughout.

| Replay time (UTC) | `COINBASE.BTCUSD` | `BINANCE.BTCUSDT` |
| --- | --- | --- |
| 10:00–10:15 | Tokyo | Tokyo |
| 10:15–10:30 | Tardis | Tokyo |
| 10:30–10:45 | Tokyo | Tokyo |

At each switch, replay folds the incoming source's earlier book updates into
a single snapshot at the boundary and discards earlier trades. If the primary
archive has no segments for an eligible instrument, Tardis can cover the
entire window.

Replay tolerates up to five seconds between primary segments and ignores
gaps shorter than one second at the window edges when primary data exists.
Runs that require coverage through the end also check shorter trailing gaps.
A quiet or invalid feed inside a recorded segment does not trigger fallback.
See [Feed Validity](../../architecture/feed-validity.md).

### How receive times change

In the example, replay models a **106 ms** trip from Northern Virginia to
Tokyo. To fill 10:15–10:30 UTC, it reads Tardis from 10:14:59.894 up to
10:29:59.894 UTC (exclusive), then adds 106 ms to each receive timestamp.
The exchange timestamp (`venue_timestamp_ns`) stays unchanged.

| One-way shift (ms) | Target `tok` | Target `fal` | Target `nova` | Target `lon` |
| --- | ---: | ---: | ---: | ---: |
| Recorded in `tok` | 0 | 118 | 106 | 112 |
| Recorded in `nova` | 106 | 45 | 0 | 36 |
| Recorded in `lon` | 112 | 12 | 36 | 0 |

::: warning Check timing-sensitive results
The shift models network travel time only. Even with a zero shift, two
collectors can see different updates at different times. In one
[comparison with Tokyo](#clock-and-latency), Tardis OKX swap trades arrived
about 49.5 ms later at the median. For lead–lag research, compare results
on primary-only intervals before attributing a timing difference to the venue.
:::

### Check which source replay used

Open `<output_path>.source_manifest.json` after
`HistoricalResearchClient.sample_signals`, or `source_manifest.json` in the
simulation output directory after `StrategySimulation.run` or
`StrategySimulationBatch.run`.

Look for `source: "tardis_fallback"` in each instrument's spans. In the
Coinbase example, the middle span has `colo: "trds"`, `recording_colo: "nova"`
and `shift_ns: 106000000`. The bounds `start_ns` and `end_ns` are in Tokyo
replay time. A missing `shift_ns` means zero shift.

## Simulation

Tardis changes the recording source. The instrument still determines whether
matching is available on receive time and on
[venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).
Use the underlying [venue’s market data page](README.md) for its queue model,
book lead and fill assumptions. For example, [Coinbase](coinbase.md#simulation)
keeps its 100 ms book lead. Differences in collector latency can change which
book reductions and trades fall within that window on receive time.

## Populate `trds`

Register `trds,"Tardis.dev historical backfill"` in your control repo's `deploy/colos.csv`. Write the
[instrument mapping](#instruments) in Tardis format. For the Coinbase example,
save this as `tardis-instruments.json`.

```json
{"instruments": [{"exchange": "coinbase", "symbol": "BTC-USD"}]}
```

Backfill a window that includes the shifted start and enough history to seed
the book. For example, to cover the gap above on December 1, 2026, use the
[standard backfill workflow](../../operations/data-backfill/README.md#tardis).

```bash
MARKET_DATA_RECORDED_INSTRUMENTS=./tardis-instruments.json \
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange tardis \
  --start 2026-12-01T10:00:00Z \
  --end 2026-12-01T10:30:00Z \
  --market-data-root /data/market_data/trds \
  --segment-seconds 900
```

Leave out `--catalog-root` when backfilling locally so the cached manifests
keep their entries for segments you haven't downloaded. Then rerun prefetch.

After downloading segments, prefetch checks them together with local backfills
in the market directory replay selects. It also looks across UTC midnight
for segments that started the previous day. Prefetch stops if it finds an
unreadable header, an unfinished write in the window, or overlapping closed
segments. Inspect the files named in the error before retrying.

Prefetch uses the Rust replay reader to compile each segment's Avro schema.
It decodes records during the initial snapshot search, looking back up to
15 minutes and stopping at the first file with a usable snapshot. An earlier
snapshot can bring more files into replay. Prefetch checks those files for
overlap without counting them toward coverage of the requested window.

The standard release build includes `target/release/tardis_prefetch`.
To use a different build, set `MONTE_TARDIS_PREFETCH_BINARY` to its path.
Without either binary, prefetch uses Cargo from the source checkout.

Remote strategy simulations automatically use `--require-end-coverage`.
Pass this flag when manually prefetching for a simulation to catch even a
fraction of a second missing at the end of the window.

Check your Tardis plan for historical coverage and the Coinbase market data
license for restrictions on redistribution and AI/ML training.

### Instruments

`tardis_backfill` resolves each `(exchange, symbol)` entry in `MARKET_DATA_RECORDED_INSTRUMENTS` against `GET https://api.tardis.dev/v1/exchanges/{exchange}` (so historically delisted markets still resolve) and maps it onto `monte`'s canonical `InstrumentId`:

| Tardis `exchange` | `monte` Venue | Kind | Example Tardis `symbol` | Canonical `InstrumentId` |
| --- | --- | --- | --- | --- |
| `binance` | `BINANCE` | Spot | `BTCUSDT` | `BINANCE.BTCUSDT` |
| `binance-futures` | `BINANCE` | Linear Perp | `BTCUSDT` | `BINANCE.BTCUSDTP` |
| `bitget` | `BITGET` | Spot | `BTCUSDT` | `BITGET.BTCUSDT` |
| `bitget-futures` | `BITGET` | Linear Perp | `BTCUSDT` | `BITGET.BTCUSDTP` |
| `bybit-spot` | `BYBIT` | Spot | `BTCUSDT` | `BYBIT.BTCUSDT` |
| `bybit` | `BYBIT` | Linear Perp | `BTCUSDT` | `BYBIT.BTCUSDTP` |
| `coinbase` | `COINBASE` | Spot | `BTC-USD` | `COINBASE.BTCUSD` |
| `crypto-com` | `CDC` | Spot / Perp | `BTC_USDT`, `BTCUSD-PERP` | `CDC.BTCUSDT`, `CDC.BTCUSDP` |
| `gate-io` | `GATE` | Spot | `BTC_USDT` | `GATE.BTCUSDT` |
| `gate-io-futures` | `GATE` | Linear Perp | `BTC_USDT` | `GATE.BTCUSDTP` |
| `hyperliquid` | `HYPERLIQUID` | Perp / Spot | `BTC`, `@107`, `PURR-USDC`, `XYZ-TSLA` | `HYPERLIQUID.BTCUSDCP`, `HYPERLIQUID.HYPEUSDC`, `HYPERLIQUID.PURRUSDC`, `HYPERLIQUID.XYZ.TSLAUSDCP` |
| `kraken` | `KRAKEN` | Spot | `BTC-USD` | `KRAKEN.BTCUSD` |
| `kucoin` | `KUCOIN` | Spot | `BTC-USDT` | `KUCOIN.BTCUSDT` |
| `kucoin-futures` | `KUCOIN` | Linear Perp | `XBTUSDTM` | `KUCOIN.BTCUSDTP` |
| `lighter` | `LIGHTER` | Perp / Spot | `0` (numeric `market_id`) | `LIGHTER.ETHUSDCP` |
| `okex` | `OKX` | Spot | `BTC-USDT` | `OKX.BTCUSDT` |
| `okex-swap` | `OKX` | Linear Perp | `BTC-USDT-SWAP` | `OKX.BTCUSDTP` |
| `polymarket` | `POLYMARKET` | Prediction | `<token_id>` | `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` |
| `upbit` | `UPBIT` | Spot | `KRW-BTC` | `UPBIT.BTCKRW` |

Opaque-ID venues also query their public metadata APIs: Hyperliquid `@index` spot & builder-dex perps (`HYPERLIQUID_INFO_URL`), Lighter numeric `market_id`s (`LIGHTER_REST_URL`), and Polymarket outcome `token_id`s (`POLYMARKET_GAMMA_URL`, which resolves closed/historical markets too). Every segment header embeds its `market_definition` JSON so replay and the catalog need no external config.

## How the archive is built

Backfill supports spot, linear perpetuals and prediction markets. The resolver
rejects dated futures and inverse contracts. Segments preserve venue-native
sizes. Replay scales Gate, KuCoin and OKX perpetual contract counts using
`instrument-metadata.json`.

### Book

- **Inputs:** Tardis's downloadable CSV datasets (`incremental_book_L2`, `trades`, and `book_ticker`).
- **Seeding:** Tardis emits full L2 snapshots at `00:00 UTC` (and on collector reconnects). `tardis_backfill` streams from `00:00 UTC` of the first day to seed a `LocalBook`, writes a seed `Snapshot` at `WRITE_START_NS`, and writes a periodic `Snapshot` every 60 seconds into `events/`.
- **BBO overlay:** Because `incremental_book_L2` is throttled on several venues (e.g. 100 ms on Binance and post-May-2026 OKX; 500 ms–5 s on pre-Dec-2026 Hyperliquid) while `book_ticker` comes from native fast BBO channels, `TardisBookState` overlays fresher `Bbo` updates onto the canonical L2 book using exchange `timestampNs`, keeps the book uncrossed, and reconciles overlaid prices back to the canonical book once L2 depth catches up.

### Trades and book alignment

- Trades come from Tardis's `trades` CSV dataset with aggressor `side` (`buy`/`sell`), `price`, `size`, and optional `tradeId`.
- **No RPI or block flags:** the `trades` dataset does not say which trades bypassed the visible book. Retail Price Improvement (RPI) trades on Binance, Bitget, Bybit, KuCoin and OKX, and Bybit block trades, therefore replay from `trds` as ordinary trades wherever the dataset includes them. In simulation they can fill orders and use up queue that the venue's own recording would leave alone. See [Off-book trades](../../concepts/simulator-fill-model/level-venues.md#off-book-trades).
- All three CSV streams (`incremental_book_L2`, `book_ticker`, `trades`) are stream-merged in monotonic `(receivedTimestampNs, timestampNs, sort_rank)` order in O(book) memory.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (`local_timestamp` in µs × 1,000).
- **Venue clock:** `timestampNs` (`timestamp` in µs × 1,000), exposed as `venue_timestamp_ns`.
- **Measured receive-time offset vs. Tokyo live recordings:** Matched on BTC public trades (`2026-12-12 00:15–00:30 UTC`) against a live recorder in Tokyo. Sign convention is `tokyo_recv − tardis_recv` in ms (**negative** means the Tokyo recorder received the trade earlier; **positive** means Tardis received it earlier).

  | Venue / Sub-exchange | Tardis ID | `tokyo − tardis` p25 (ms) | **p50 (ms)** | p75 (ms) | `tokyo − venue` p50 (ms) | `tardis − venue` p50 (ms) |
  | --- | --- | ---: | ---: | ---: | ---: | ---: |
  | Binance Spot | `binance` | −1.15 | **−1.03** | −0.16 | +2.10 | +2.26 |
  | Binance USDS-M Perp | `binance-futures` | −2.00 | **−1.84** | −1.67 | +1.68 | +3.51 |
  | Bitget Spot | `bitget` | −2.04 | **−0.51** | +3.34 | +12.98 | +11.86 |
  | Bitget Perp | `bitget-futures` | −10.09 | **−3.67** | −1.50 | +11.46 | +16.84 |
  | Bybit Spot | `bybit-spot` | −2.34 | **−2.11** | −1.91 | +5.29 | +7.39 |
  | Bybit Linear Perp | `bybit` | −7.94 | **−7.73** | −7.51 | +5.49 | +13.21 |
  | Gate Spot | `gate-io` | −2.92 | **−2.51** | −1.81 | +1.64 | +4.76 |
  | Gate Perp | `gate-io-futures` | −2.21 | **−1.14** | +0.29 | +8.95 | +10.31 |
  | Hyperliquid Perp | `hyperliquid` | −10.12 | **−2.26** | −1.69 | +245.69 | +251.08 |
  | Lighter Perp | `lighter` | −1.41 | **−0.76** | +0.35 | +4.67 | +55.20\* |
  | OKX Spot | `okex` | −8.36 | **−7.60** | −6.91 | +4.35 | +11.91 |
  | OKX Swap | `okex-swap` | −50.13 | **−49.49** | −48.98 | +3.98 | +53.54 |
  | Upbit Spot | `upbit` | −0.45 | **+1.13** | +9.42 | +95.86 | +92.22 |

  \*Lighter's Tardis `timestamp` field carries a coarser millisecond timestamp rather than the microsecond trade match time; `tokyo_recv − tardis_recv` is unaffected.

  - **Non-Tokyo venues:** Tardis records Coinbase (`coinbase`) and Kraken (`kraken`) close to those exchanges rather than in Tokyo, so Tardis leads a Tokyo recorder by **+106 ms** median on Coinbase (p25 +81.2, p75 +131.5) and **+112 ms** median on Kraken (p25 +109.2, p75 +117.2).
  - **OKX Swap note:** Unlike OKX Spot (−7.6 ms), Tardis's `okex-swap` feed trails a Tokyo recorder by a steady **~49.5 ms** (IQR 1.2 ms), indicating its collector for `okex-swap` sits farther from OKX's matching engine or subscribes to a higher-latency stream.

### Dataset gaps

- **Daily reconnect gap:** Tardis re-subscribes WebSockets at `00:00 UTC` each day to record fresh snapshots (typically a 300–3000 ms gap).
- **Missing `book_ticker`:** On historical dates before a venue's `book_ticker` dataset existed (HTTP 404), `tardis_backfill` skips `book_ticker` cleanly and continues with `incremental_book_L2` + `trades`.
- **Feed validity** follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Backfill configuration

`tardis_backfill` reads the following settings.

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `TARDIS_API_KEY` | Conditional | *(none)* | Required for paid dates; omit for free 1st-of-month UTC sample days |
| `TARDIS_API_URL` | No | `https://api.tardis.dev/v1` | Metadata API base URL |
| `TARDIS_DATASETS_URL` | No | `https://datasets.tardis.dev/v1` | Datasets base URL (also accepts `file:///path` for local fixtures/tests) |
| `HYPERLIQUID_INFO_URL` | No | `https://api.hyperliquid.xyz/info` | Used when resolving Hyperliquid `@index` spot or builder-dex symbols |
| `LIGHTER_REST_URL` | No | `https://mainnet.zklighter.elliot.ai` | Used when resolving Lighter numeric `market_id` symbols via `orderBooks` |
| `POLYMARKET_GAMMA_URL` | No | `https://gamma-api.polymarket.com` | Used when resolving Polymarket CLOB `token_id` symbols |
| `MARKET_DATA_RECORDED_INSTRUMENTS` | Yes | *(none)* | Path to JSON file listing `{ "exchange", "symbol" }` entries |
| `MARKET_DATA_SEGMENT_SPOOL` | Yes | *(none)* | Spool directory, or `none` for unregistered/local runs |

### Output

```text
MARKET_DATA_ROOT/   # e.g. /data/market_data/trds
  tardis/
    <tardis_exchange>/
      events/<tardis_symbol>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Schema:** [tardis_market_event.avsc](../../../crates/market_data/schemas/tardis_market_event.avsc) (`io.tardis.marketdata.v1`).
