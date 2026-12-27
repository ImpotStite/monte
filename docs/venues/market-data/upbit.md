# Upbit Market Data

Live-only top-30 snapshot level-book and trade feed for Upbit spot markets.

| | |
| --- | --- |
| **Products & IDs** | Spot markets (`UPBIT.BTCKRW`, `UPBIT.BTCUSDT`, `UPBIT.ETHBTC`; defaults to Upbit Korea KRW, BTC, and USDT quotes) |
| **Book** | Full top-30 aggregate L2 snapshots (`orderbook` `{code}.30`) every ~100 ms on change; **not** depth-capped (`caps_book_depth` is off) |
| **Trades vs. book** | **Mixed (~54% book first, ~46% trade first)** — local trade book-cleaning is **off**. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's trade stream docs on 2026-12-27 |
| **Per-event updates** | **No** for book (`orderbook` `{code}.30` sends top-30 snapshots throttled to ~100 ms on change); **Yes** for trades (`trade` emits one message per trade). |
| **Same-event correlation** | **No** — book rows have `sourceSequence = null`, trades carry `sequential_id`, and no order or match ID links trades to each other or to an `orderbook` snapshot. |
| **Venue time ⇒ distinct event** | **No** — `orderbook` uses the ~100 ms snapshot `timestamp` while trades use matching-engine `trade_timestamp` (and publish `timestamp` in `eventTimestampNs`), so a trade and the snapshot reflecting it routinely have different timestamps. |
| **Clock** | Replay on `receivedTimestampNs`; venue `timestamp` / `trade_timestamp` in `timestampNs` and publish `timestamp` in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds on the first `orderbook` snapshot (every message is a full image); **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#upbit) (60 ms book lead, explicit `fees_bps` required) |
| **Units** | Base units (spot only, `BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **`QUOTE-BASE` native market codes flip in canonical IDs:** Upbit spells markets quote-first (`KRW-BTC`, `USDT-BTC`, `BTC-ETH`), while canonical instrument IDs follow repo-wide base-first order (`UPBIT.BTCKRW`, `UPBIT.BTCUSDT`, `UPBIT.ETHBTC`).
- **~46 ms trade publish delay splits trade/book order ~54/46:** over half of trades arrive after the 100 ms `orderbook` snapshot that already reflects them, so `SourceExchange::trades_lead_the_book` is off to avoid double-subtracting liquidity.
- **Re-subscribing replaces the subscription and can emit stale snapshots:** sending a new subscription array on an open connection replaces prior codes (so the recorder always re-sends the combined list) and can trigger an older `SNAPSHOT` frame for already-subscribed markets, which the recorder drops if older than the last applied `timestamp`.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"market": "KRW-BTC"}` (Upbit's market code in `QUOTE-BASE` format, such as `KRW-BTC`, `USDT-BTC`, or `BTC-ETH`).
- **Instrument ID:** base then quote currency (`UPBIT.<BASE><QUOTE>`), matching every other spot venue in the repository (`KRW-BTC` → `UPBIT.BTCKRW`, `USDT-BTC` → `UPBIT.BTCUSDT`, `BTC-ETH` → `UPBIT.ETHBTC`), defined in `crates/venues/src/upbit.rs`.
- **Validation:** at startup and whenever the recorded-instruments file changes, the recorder looks each configured market up on `/v1/orderbook/instruments` (`UPBIT_REST_URL`, query `?markets=...`) and refuses any market the venue does not list.
- **Units:** Upbit lists only spot markets, whose sizes are in base units (`BASE_UNIT_VENUES`), so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, market code, kind (`spot`), base, quote, and `tick_size` under `market_definition`, so a market any installation recorded replays and registers without a checked-in config; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue channels:** `orderbook` (depth 30 via `{code}.30`) and `trade` (`is_only_realtime: true`) on Upbit's public WebSocket v1 endpoint (`wss://api.upbit.com/websocket/v1`) using `format: "SIMPLE"` (abbreviated JSON keys, ~30% smaller wire frames than `DEFAULT`).
- **Full top-30 snapshots:** every `orderbook` message is a full aggregate L2 `Snapshot` (up to 30 levels per side), throttled to a ~100 ms cadence when the book changes. Trailing zero-price/zero-size padding units (when a thin side has fewer than 30 levels) are dropped at decode time.
- **One unnamed order per level:** Upbit's `orderbook` has no order IDs, so replay and the live stream represent each price level as one aggregate level.
- **No Engine depth cap:** because Upbit caps `orderbook` at 30 levels per side, the Engine does not apply `max_book_depth_bps` depth capping (`SourceExchange::caps_book_depth` is off).
- **Re-subscribe semantics (verified live 2026-12-06):** sending a new subscription array on an open connection replaces the previous subscription (subscribing to a new code alone stops delivery of earlier codes, while re-sending the combined list keeps earlier codes without doubling updates). Because Upbit emits a fresh `SNAPSHOT` orderbook frame for already-subscribed markets on re-subscribe that can be older than the latest `REALTIME` orderbook, the recorder ignores any orderbook whose venue `timestamp` is older than the last applied orderbook for that market.

### Trades and book alignment

- **Public trades (`trade`):** subscribed with `is_only_realtime: true`; any `stream_type == "SNAPSHOT"` trade frame is also skipped at decode time so connects and resubscribes never replay a pre-subscribe print.
- **Side, trade ID, & filtering:** `ask_bid` is the aggressor side (`BID` = buy aggressor lifting asks → `Buy`; `ASK` = sell aggressor hitting bids → `Sell`), normalized at archive time. `sequential_id` is stored as both `sourceSequence` and `tradeId`. Trades without a positive price and size are dropped by the normalizer (`level_events::is_print`).
- **Mixed ordering (~54% book first, ~46% trade first):** Upbit emits `orderbook` snapshots on a 100 ms grid, while `trade` messages carry a ~46 ms median publish delay (`timestamp - trade_timestamp`: p10 35 ms, p50 46 ms, p90 54 ms). In a 463-trade live sample across six KRW markets (2026-12-06), 249 trades (53.8%) had `trade_timestamp <= last_book_timestamp` (already reflected in the prior book snapshot) and 214 (46.2%) arrived before the next 100 ms snapshot.
- **No local trade book-cleaning:** enabling naive leading-trade subtraction would double-subtract on over half of all trades, so `SourceExchange::trades_lead_the_book` is `false`; see [Handling Leading Trades](../../analysis/leading-trades.md#upbit).

### Clock and latency

- **Replay clock (`receivedTimestampNs`):** recorder's local socket-read clock when the frame arrived. Replay and live trading run on this clock.
- **Venue time (`timestampNs`):** Upbit's millisecond `timestamp` on `orderbook` snapshots and `trade_timestamp` (matching-engine execution time) on `trade` messages. Both replay and the live stream normalize through `LevelEvent::into_updates`, exposing it as `MarketUpdateHeader::venue_timestamp_ns`.
- **Publish time (`eventTimestampNs`):** Upbit's millisecond `timestamp` on both `orderbook` and `trade` rows (on trades, this is the ~46 ms-later message publish time, matching Binance's `eventTimestampNs`). Preserved in the archive for offline publish-lag and transit-latency analysis and ignored by replay; see [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **`supports_venue_time`:** `true`.

## Gaps and Validity

- **Seeding:** every `orderbook` message is a full top-30 venue snapshot. Replay (`LevelArchive::seeds_from_snapshot = true`) seeds on the newest venue snapshot at or before start, and live Feeds (`SourceExchange::feed_waits_for_a_snapshot = true`) wait for the first venue snapshot on the live stream.
- **Idle keepalive & silence:** Upbit closes idle WebSocket connections after 120 s with no traffic; the recorder sends a WebSocket ping every 30 s and exits after 90 s of silence so quiet markets stay connected and half-open sockets restart promptly.
- **Disconnects & backfill:** Upbit is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)). The recorder exits with an error when the connection closes or returns an error frame, and systemd restarts it.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 60 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

Upbit sends snapshots of the top 30 levels about 100 ms apart. Within the
60 ms window, the simulator [matches a delayed trade](../../concepts/simulator-fill-model/level-venues.md#which-reduction-can-a-delayed-trade-explain)
to a reduction if the trade's exchange timestamp falls after the previous
snapshot and at or before the snapshot showing the reduction. A trade
stamped later than that snapshot cannot explain the reduction even if it
arrives just 1 ms later. A trade without an exchange timestamp uses receipt
order. Multiple changes can net out between snapshots.

Set `fees_bps` explicitly.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `upbit_recorder` (`crates/market_data/src/upbit.rs`), run as `monte-recorder-upbit`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "upbit",
    "binary": "upbit_recorder",
    "instruments": [
      { "market": "KRW-BTC" },
      { "market": "KRW-ETH" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `UPBIT_WS_URL` | `wss://api.upbit.com/websocket/v1` | Public WebSocket v1 endpoint |
  | `UPBIT_REST_URL` | `https://api.upbit.com` | `/v1/orderbook/instruments` lookup |

### Output

```text
MARKET_DATA_ROOT/upbit/events/<market>/YYYY/MM/DD/START_STOP.avro
```

- **Schema:** one event stream of Avro OCF segments, schema [upbit_market_event.avsc](../../../crates/market_data/schemas/upbit_market_event.avsc), sharing the `LevelPayload` union and `replay::level_archive` reader with the other level-book venues.
- **Segment naming and rotation** are shared with the other public WebSocket recorders; see [Shared Layout](../../reference/market-data-spec/public-feeds.md#shared-layout).

### Venue documentation

- [Upbit Developer Center — API Overview](https://global-docs.upbit.com/reference/api-overview)
- [Upbit WebSocket Orderbook](https://global-docs.upbit.com/reference/websocket-orderbook)
- [Upbit WebSocket Trades](https://global-docs.upbit.com/reference/websocket-trade)
