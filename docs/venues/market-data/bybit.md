# Bybit Market Data

Live-only merged multi-depth level-book and trade feed for Bybit spot and linear perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BYBIT.MONUSDT`) and linear perpetuals (`BYBIT.MONUSDTP`) |
| **Book** | Merged from 4 depths (`orderbook.1`, `50`, `200`, `1000` at 10 / 20 / 100 / 200 ms) plus 1-minute full book images (since 2026-10-29); capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade except block and RPI prints to the book on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): flagged on spot and futures, and the recorded book leaves RPI orders out |
| **Per-event updates** | **No** for book (merges time-conflated depths: `orderbook.1` / SBE `ob.rpi.1.sbe` at 10 ms, `orderbook.50` / SBE `ob.50.sbe` at 20 ms, `orderbook.200` at 100 ms, `orderbook.1000` at 200 ms, suppressing empty merged diffs); **Yes** for trades (`publicTrade` / SBE `publicTrade.sbe` emit one row per fill). |
| **Same-event correlation** | **Yes for trades; partial for book** — both book depths and trades archive Bybit's cross-sequence `seq` in `sourceSequence`, so equal `seq` links fills from the same matching-engine cross event (and matches book `seq` when not skipped by 10–200 ms conflation, though intermediate trades usually have `trade.seq < book.seq`). |
| **Venue time ⇒ distinct event** | **No** — conflated book updates carry one `cts` (falling back to publish `ts`; synthetic minute images use receive time), and hybrid SBE-fast (µs) + JSON-deep (ms) modes record different timestamp precisions across lanes. |
| **Clock** | Replay on `receivedTimestampNs`; venue event time preserved in `timestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Replay seeds from 1-minute images (≤ 15 min lookback); live valid after `LEVEL_UPDATES_TO_SEED` updates and complete within 60 s; **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · [Bybit Order Entry](../order-entry/bybit.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- Block and RPI prints reach trade signals in live trading and replay. They leave visible depth unchanged. In simulation, an RPI print [fills only orders priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades) and clears the queue ahead of them; a block print fills nothing and moves no queue. Prints without either flag retain normal book impact. Every Bybit recording has both flags, except [Tardis backfills](tardis.md#trades-and-book-alignment).
- **No Retail Price Improvement (RPI) orders:** none of the recorded depths include `orderbook.rpi` (and SBE `ob.rpi.1.sbe` drops its RPI fields, recording only normal bid/ask liquidity). RPI accounts for up to half the best-level size on BTC/ETH spot and most of it on MON, but fills only against retail orders from Bybit's own interface and cannot be taken by API orders.
- **Pre-2026-10-29 recordings used `orderbook.50` alone with no minute images:** replay outside 15 minutes of a subscribe builds its book from level updates (`LEVEL_UPDATES_TO_SEED`) rather than seeding from a full image.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "linear", "symbol": "MONUSDT"}`. Spot and linear perpetuals list the same symbols, so `category` is required (`linear` is the perpetual).
- **Instrument ID:** spot is the symbol (`BYBIT.MONUSDT`); a perpetual appends `P` (`BYBIT.MONUSDTP`), defined in `crates/venues/src/bybit.rs` with no exceptions.
- **Validation:** at startup and whenever the recorded-instruments file changes, the recorder looks each market up on `/v5/market/instruments-info` (`BYBIT_REST_URL`) and refuses unlisted symbols or linear symbols that are not perpetuals settled in their quote currency.
- **Units:** quantities are base units, so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, category, symbol, base, quote, tick size, and quantity step under `market_definition`. Older segments name their market through their market directory's sidecar; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue channels:** `orderbook.<depth>.<symbol>` at depths `1`, `50`, `200`, and `1000`, plus `publicTrade.<symbol>`. Each depth sends one venue snapshot on subscribe, then level changes: 1 level every 10 ms, 50 every 20 ms, 200 every 100 ms, and 1,000 every 200 ms.
- **Fast/deep WebSocket split:** fast channels (`orderbook.1`, `orderbook.50`, and `publicTrade`) run on a dedicated WebSocket connection separate from deep channels (`orderbook.200` and `orderbook.1000`), and the event loop polls the fast socket ahead of the deep socket. This prevents large 1,000-level venue snapshots and gap-resubscribe bursts from causing TCP head-of-line blocking on 10 ms touch updates. When only fast depths are configured (`BYBIT_ORDERBOOK_DEPTHS=1,50`), no deep connection is opened.
- **Optional SBE fast lane (MMWS):** setting `BYBIT_SPOT_SBE_WS_URL` / `BYBIT_LINEAR_SBE_WS_URL` (e.g., `wss://<mmws-host>/v5/public-sbe/spot` or `/linear`) switches the fast connection to Bybit's binary SBE channels (`ob.rpi.1.sbe.<symbol>`, `ob.50.sbe.<symbol>`, `publicTrade.sbe.<symbol>`) with microsecond timestamps and smaller binary payloads, while keeping `orderbook.200` / `orderbook.1000` on the JSON deep connection. From `BestOBRpiEvent` (template 20000), only the normal (non-RPI) bid/ask fields are recorded.
- **Multi-depth merging:** the recorder keeps each depth's book as sent and takes each price from the most recently generated book, by Bybit's `seq`, that reaches it (`bybit::merged_book`). It records the level changes each message makes to the merged book (~65 merged changes/s on BTC perp, 50 on ETH perp, and 12 on MON perp on 2026-10-29).
- **Minute book images:** the recorder archives the full merged book on start, when a depth deeper than 1 restarts, and every minute (since 2026-10-29).
- **No RPI:** no recorded depth shows Bybit's Retail Price Improvement orders. The recorder omits the separate `orderbook.rpi` stream (and ignores the RPI fields in SBE `BestOBRpiEvent`): RPI is up to half the size at the best price on BTC and ETH spot and most of it on MON, but is not liquidity an API order can take.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from merged recorder's minute images on 2026-10-29):

  | | BTC | ETH | MON |
  | --- | --- | --- | --- |
  | **Perp** | 1,000 levels/side (~25 bps) | 1,000 (~60 bps) | 572 bids / 1,000 asks (bids reach ~8,800 bps) |
  | **Spot** | 1,000 (~75–90 bps) | 1,000 (~105–145 bps) | 321 bids / 1,000 asks (bids reach ~9,900 bps) |

### Trades and book alignment

- **Public trades (`publicTrade`):** messages carry several trades each. Trades without a positive price and size are archived but dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trades lead the book:**
  - 502 of 523 matched spot `BTCUSDT` trades and 3,211 of 3,491 perpetual ones arrived before the book change that showed them, with changes following within 31 ms (measured on 50-level recordings before the merged recorder).
  - In an earlier sample of 100 MON perp trades, 96 led the book, with exact-batch matches following at a median of 8 ms.
  - Accordingly, `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its book on arrival; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md#bybit-exact-batch-examples).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder's clock when the message arrived). Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** the venue's event time is preserved as `timestampNs`. `supports_venue_time` is `true` for both spot and linear perpetuals.

## Gaps and Validity

- **Seeding:**
  - **Replay** seeds from the newest archived book image within 15 minutes before start, then replays events after it. Recordings before 2026-10-29 seed from a snapshot only within 15 minutes of a subscribe, and otherwise build the book from level updates (`LEVEL_UPDATES_TO_SEED`).
  - **Live** marks a feed valid after `LEVEL_UPDATES_TO_SEED` level updates (as on Coinbase or OKX, since pre-2026-10-29 recordings have no image to wait for). The next minute image replaces the book, so it is complete within 60 s. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Disconnects & backfill:** Bybit is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)). When either connection closes, fails, or is silent for 60 s, the recorder drops both and [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `Snapshot`, resubscribes every market for new venue snapshots, and writes on into the open segments. Trades during the gap are lost.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

### Recording history

| Before | Difference in archived segments |
| --- | --- |
| **2026-10-29** | Recorded `orderbook.50` alone (one venue snapshot on subscribe, then level changes every 20 ms) with no multi-depth merging and no minute book images. |

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

The merged book combines changes over 10–200 ms. Several trades can advance the
queue before a single book update shows their combined effect. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#bybit-spot-and-perpetual).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `bybit_recorder` (`crates/market_data/src/bybit/`), run as one systemd unit per category (`monte-recorder-bybit-spot` and `monte-recorder-bybit-perp`). A unit with `BYBIT_CATEGORY` set refuses entries of the other category.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "bybit-perp",
    "binary": "bybit_recorder",
    "extra_env": {
      "BYBIT_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "linear", "symbol": "MONUSDT" },
      { "category": "linear", "symbol": "BTCUSDT" }
    ]
  }
  ```

  For spot, use `"name": "bybit-spot"`, `"BYBIT_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Bybit books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "BYBIT.MONUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BYBIT_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `BYBIT_ORDERBOOK_DEPTHS` | `1,50,200,1000` | Comma-separated depths to merge (`1`, `50`, `200`, `1000`); see `crates/market_data/src/bybit/merged_book.rs` |
  | `BYBIT_SPOT_WS_URL` | `wss://stream.bybit.com/v5/public/spot` | Spot WebSocket URL (used for deep lane, and fast lane when SBE is unset) |
  | `BYBIT_LINEAR_WS_URL` | `wss://stream.bybit.com/v5/public/linear` | Linear perpetual WebSocket URL (`BYBIT_PERP_WS_URL` alias) |
  | `BYBIT_WS_URL` | *(none)* | Fallback for both JSON WebSocket URLs |
  | `BYBIT_SPOT_SBE_WS_URL` | *(none)* | Optional Spot MMWS SBE URL (`wss://<mmws>/v5/public-sbe/spot`) for the fast lane (`1`, `50`, trades) |
  | `BYBIT_LINEAR_SBE_WS_URL` | *(none)* | Optional Linear MMWS SBE URL (`wss://<mmws>/v5/public-sbe/linear`, `BYBIT_PERP_SBE_WS_URL` alias) for the fast lane |
  | `BYBIT_SBE_WS_URL` | *(none)* | Fallback for both SBE WebSocket URLs |
  | `BYBIT_REST_URL` | `https://api.bybit.com` | `/v5/market/instruments-info` lookup |

### Output

```text
MARKET_DATA_ROOT/bybit/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

- `<category>` is `spot` or `linear`.
- **Schema:** [bybit_market_event.avsc](../../../crates/market_data/schemas/bybit_market_event.avsc).

### Venue documentation

- [Bybit public orderbook stream](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)
- [Bybit public trade stream](https://bybit-exchange.github.io/docs/v5/websocket/public/trade)
- [Bybit SBE market data](https://bybit-exchange.github.io/docs/v5/sbe/sbe-basic-info)
