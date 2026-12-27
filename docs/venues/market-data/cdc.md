# Crypto.com (CDC) Market Data

Live-only incremental level-book and trade feed for Crypto.com Exchange spot pairs and linear perpetual swaps.

| | |
| --- | --- |
| **Products & IDs** | Spot pairs (`CDC.BTCUSD`, `CDC.BTCUSDT`) and linear perpetual swaps (`CDC.BTCUSDP`, `CDC.MONUSDP`) |
| **Book** | Incremental deltas (`book.<instrument_name>.50`, `SNAPSHOT_AND_UPDATE`, 50 levels/side at 10 ms cadence, `pu`/`u`-sequenced) plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade to the book on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** for book (`book.<instrument>.50` conflates deltas every 10 ms); **Yes** for trades (`trade` emits per-fill entries, batched in WebSocket frames). |
| **Same-event correlation** | **No** — book rows archive `u` in `sourceSequence` while trades set `sourceSequence = null` and carry `tradeId` (`d`); no order or match ID links trades to each other or to a book diff. |
| **Venue time ⇒ distinct event** | **No** — 10 ms book diffs carry a single `tt` (falling back to publish `t`; synthetic minute images use `receivedTimestampNs`), so a trade's `t` routinely differs from the book diff reflecting it. |
| **Clock** | Replay on `receivedTimestampNs`; matching-engine `tt` (or `t`) in `timestampNs` and book publish `t` in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#cdc) (no book lead) |
| **Units** | Base units (`BASE_UNIT_VENUES`, `contract_size == "1"`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Subscribe-reply historical trades & newest-first batches:** `trade.<instrument_name>` returns the last 50 historical trades on subscribe (`id > 0`) and sends multi-trade batches newest-first. The recorder drops `id > 0` replies, guards with `INITIAL_LOOKBACK_SECONDS` (5 s default), and preserves the order of the remaining trades in Avro and NATS.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"instrument_name": "BTC_USD"}` for spot (`CCY_PAIR`), or `{"instrument_name": "BTCUSD-PERP"}` for a linear perpetual swap (`PERPETUAL_SWAP`). Crypto.com's native `instrument_name` is globally unique across spot and perpetuals.
- **Instrument ID:** base and quote joined without separators, plus `P` for a perpetual (`CDC.BTCUSD` for `BTC_USD`, `CDC.BTCUSDT` for `BTC_USDT`, `CDC.BTCUSDP` for `BTCUSD-PERP`, `CDC.MONUSD` for `MON_USD`, `CDC.MONUSDP` for `MONUSD-PERP`), defined in `crates/venues/src/cdc.rs`.
- **Validation:** at startup (and on config refresh), the recorder resolves every entry against `GET https://api.crypto.com/exchange/v1/public/get-instruments` and refuses unlisted symbols, dated `FUTURE` instruments, perpetuals with `contract_size != "1"`, unsafe directory characters (such as `@`), or duplicate instrument names.
- **Units:** both spot pairs and perpetual swaps (`contract_size == "1"`) report quantities in base units; `CDC` is in `BASE_UNIT_VENUES` and needs no `instrument-metadata.json` entry.
- **Market definitions:** each segment header carries `instrument`, `kind` (`spot` or `perp`), `instrument_name`, `base`, `quote`, `tick_size` (`price_tick_size`), `qty_step` (`qty_tick_size`), `price_decimals` (`quote_decimals`), and `qty_decimals` (`quantity_decimals`) under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoint & channel:** unified Exchange v1 public WebSocket (`wss://stream.crypto.com/exchange/v1/market`), subscribing to `book.<instrument_name>.50` with `book_subscription_type: "SNAPSHOT_AND_UPDATE"` and `book_update_frequency: 10` (10 ms).
- **Incremental deltas:** sends a full 50-level-per-side venue snapshot (`channel: "book"`) on subscribe, followed by incremental deltas (`channel: "book.update"`) every 10 ms carrying `pu` (previous update ID) and `u` (current update ID). Zero-size levels remove the price level from the book.
- **Minute book images:** the recorder maintains a local book per market and archives a full `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, `eventTimestampNs == null`, so `replay::venue_time` returns `None`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Public trades (`trade.<instrument_name>`):** returns the last 50 historical trades in the initial subscribe reply (carrying the subscribe request's positive `id`) and then pushes live trades with `id: -1`. The recorder drops the initial historical reply (`id > 0`) and guards against stale prints with `INITIAL_LOOKBACK_SECONDS` (default 5 s).
- **Side & batch ordering:** Crypto.com reports `s` as the taker (aggressor) side (`"BUY"` / `"SELL"`). Live and replay parsers reverse a marked batch if the first trade is newer than the last. They compare execution times, then trade IDs numerically when both are numbers and lexically otherwise. Older unmarked recordings already have the intended order.
- **Trades lead the book:** public trades push immediately while book updates batch on a 10 ms cadence, so live trades arrive ahead of the book update that reflects them (the latest prior book update's `tt` trails `trade.t` by a median of 9 to 10 ms). On fixture recordings of `BTC_USD` (683 trades) and `BTCUSD-PERP` (398 trades) from 2026-12-07, no trade arrived after a book update stamped later than the trade, and the next change at the traded level cut it in 82% of spot trades and 88% of perpetual trades; see [Handling Leading Trades](../../analysis/leading-trades.md#cdc).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `true` for CDC.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Venue timestamps:** book rows store Crypto.com's millisecond matching-engine last-update time (`tt`, falling back to `t`) in `timestampNs` (exposed as `venue_timestamp_ns` during replay) and the message publish time (`t`) in `eventTimestampNs`. Trade rows store trade execution time (`t`) in `timestampNs` and `null` in `eventTimestampNs` (synthetic minute images also set `eventTimestampNs` to `null`).
- **`supports_venue_time`:** `true`.

## Gaps and Validity

- **Book sequence gaps:** on `pu != last_u` (for `u > last_u`), the recorder invalidates the market's local book, emits an empty-snapshot unseed marker so live and replay consumers hold the feed invalid until resynced, stops archiving deltas for that market, and sends `unsubscribe` + `subscribe` on `book.<instrument_name>.<depth>` to trigger a fresh full `book` snapshot. Three consecutive gaps on one market exit the recorder with an error. Stale/duplicate updates (`u <= last_u`, including no-change heartbeats) are ignored without resyncing.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because CDC writes a full venue snapshot on subscribe and a minute book image from its first recording.
- **Heartbeats & silence:** Crypto.com sends `public/heartbeat` roughly every 30 s; the recorder replies immediately with `public/respond-heartbeat`. Any WebSocket error, EOF, `Close` frame, or 90 s of silence exits the recorder with an error so systemd restarts it and any recording gap shows in the segment filenames.
- **Disconnects & backfill:** Crypto.com is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

A single 10 ms book update can include several fills. Individual prints advance the
queue before the combined reduction arrives.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `cdc_recorder` (`crates/market_data/src/cdc/`), run as one systemd unit (`monte-recorder-cdc.service`) on the unified WebSocket.
- **Startup delay:** waits 1 s after connecting before sending subscribe requests, per Crypto.com's WebSocket calendar-second rate-limit guidance.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "cdc",
    "binary": "cdc_recorder",
    "instruments": [
      { "instrument_name": "BTC_USD" },
      { "instrument_name": "BTCUSD-PERP" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** CDC books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "CDC.BTCUSDP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `CDC_BOOK_DEPTH` | `50` | `50` or `10` |
  | `CDC_BOOK_UPDATE_FREQUENCY_MS` | `10` | `10`, `100`, or `500` |
  | `INITIAL_LOOKBACK_SECONDS` | `5` | Guard window against stale trade prints on subscribe |
  | `CDC_WS_URL` | `wss://stream.crypto.com/exchange/v1/market` | Optional WebSocket override (tests default to local fakes) |
  | `CDC_REST_URL` | `https://api.crypto.com` | Optional REST endpoint override |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/cdc/events/<instrument_name>/YYYY/MM/DD/<start>_<end>.avro
```

- Examples: `cdc/events/BTC_USD/2026/12/07/...avro` and `cdc/events/BTCUSD-PERP/2026/12/07/...avro`.
- **Schema:** [cdc_market_event.avsc](../../../crates/market_data/schemas/cdc_market_event.avsc), replayed via `crates/market_data/src/replay/cdc.rs` and the shared `level_archive` reader.

::: details Venue stream and transport benchmark (2026-12-07)
Crypto.com Exchange v1 exposes `book.<instrument_name>.<depth>` in `SNAPSHOT_AND_UPDATE` (delta) and `SNAPSHOT` (full periodic refresh) modes at configurable depths and cadences. We benchmarked the available options side by side on live `BTC_USD` and `BTCUSD-PERP` over 10 seconds on 2026-12-07 from the same host:

| Subscription mode | Depth | Cadence (ms) | Messages (2 markets) | `rx - tt` p50 / p95 (ms) | `rx - t` p50 / p95 (ms) | Notes |
| --- | ---: | ---: | ---: | --- | --- | --- |
| `SNAPSHOT_AND_UPDATE` | 50 | 10 | 1,204 book + 89 trade | 78 / 92 | 72 / 87 | **Chosen:** deepest and fastest delta stream, 0 seq gaps |
| `SNAPSHOT_AND_UPDATE` | 10 | 10 | 1,166 book | 77 / 103 | 72 / 98 | Same latency as depth 50, 5× shallower |
| `SNAPSHOT_AND_UPDATE` | 50 | 100 | 141 book | 81 / 102 | 75 / 80 | 8.5× coarser cadence |
| `SNAPSHOT` | 50 | 500 | 32 book | 81 / 104 | 75 / 80 | 37× coarser cadence, loses intra-interval changes |
| `SNAPSHOT_AND_UPDATE` | 150 | 10 | 0 | — | — | Rejected (`code: 40003: Unsupported depth/interval combination`) |

**Chosen venue stream:** `book.<instrument_name>.50` with `book_subscription_type: "SNAPSHOT_AND_UPDATE"` and `book_update_frequency: 10`, plus `trade.<instrument_name>`.
:::
