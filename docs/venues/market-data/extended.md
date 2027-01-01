# Extended Market Data

Live-only full-depth 100 ms book, 10 ms BBO overlay, and public trade feed for Extended order-book perpetual and spot markets.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`EXTENDED.BTCUSDCP`) and spot (`EXTENDED.BTCUSDC`), addressed by native `market` name (`BTC-USD`, `BTCSPOT-USD`); RFQ markets refused |
| **Book** | Full-depth 100 ms snapshot + deltas (`orderbooks/{market}`) merged with 10 ms BBO snapshots (`orderbooks/{market}?depth=1`) by `ExtendedBookMerger`; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **No local cleaning** (`trades_lead_the_book: false`; trades came first on 83% of 36,681 matched trades on 2026-12-23 and 12-26) — the Engine does not subtract trades from the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27. Request for Quote markets are a separate mechanism and are not recorded |
| **Per-event updates** | **No** for book (merges 100 ms full-depth deltas and 10 ms BBO snapshots); **Yes** for trades (`publicTrades` emits per-match prints). |
| **Same-event correlation** | **No** — `sourceSequence` (`seq`) is independent per stream (`full`, `bbo`, `trades`), and no order, match, or tx ID links streams or groups fills from one sweep. |
| **Venue time ⇒ distinct event** | **No** — `trades` stamp match time `T` while `bbo` (10 ms) and `full` (100 ms) stamp stream publish time `ts` (and synthetic minute images use receive time), so one match carries distinct timestamps across streams. |
| **Clock** | Replay on receive time (monotonically clamped across all three sockets, strictly advancing across flushes); venue ms timestamps preserved (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Waits for a `Snapshot` (subscribe image or 60 s periodic merged-book image); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (level changes, `images: false`, 5 ms book lead) · [Extended Order Entry](../order-entry/extended.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — `MARKET_DATA_RECORDED_INSTRUMENTS` is read at startup; restart the service to add or remove markets |

::: warning Watch out
- **Mixed trade-vs-book ordering (no local cleaning):** 83% of matched trades arrive before the book shows them, but the rest can trail it by tens of milliseconds. `trades_lead_the_book` is `false` because subtracting trades barely improves the book: it helped in 305 of 390 recordings but cut the time the best bid or ask was wrong by less than 10%.
- **Venue-time simulation** benefits from checking clock stability across the 100 ms full-book, 10 ms BBO, and public-trades streams.
- **No config hot-reload:** adding or removing markets requires restarting `monte-recorder-extended.service`.
- **Order-book USD/USDC markets only:** Request for Quote (`RFQ`, bilateral off-book quote markets where `isRfq: true`) and markets whose `collateralAssetName` is not `USD` or `USDC` are refused at startup.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** Extended's market name (`BTC-USD` for the BTC perpetual, `BTCSPOT-USD` for BTC spot). List markets at `GET https://api.starknet.extended.exchange/api/v1/info/markets`.
- **Instrument ID:** derived in `crates/venues/src/extended/mod.rs`. Collateral currency (`collateralAssetName` must be `USD` or `USDC`) is normalized to `USDC` (matching Hyperliquid and Lighter):

  | Market | Name | Example |
  | --- | --- | --- |
  | Perpetual (`type: "PERPETUAL"`) | `EXTENDED.<ASSET>USDCP` | `BTC-USD` -> `EXTENDED.BTCUSDCP` |
  | Spot (`type: "SPOT"`) | `EXTENDED.<BASE>USDC` (strips trailing `SPOT` from `assetName`) | `BTCSPOT-USD` -> `EXTENDED.BTCUSDC` |

- **Validation & units:** at startup, the recorder looks every configured market up on `GET /api/v1/info/markets` (`EXTENDED_REST_URL`) and refuses unlisted markets, RFQ markets (`isRfq: true`), or non-`USD`/`USDC` collateral markets. Quantities are always in base asset units, so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, market name, kind (`perp` or `spot`), base, quote, `price_tick`, `size_step`, `min_order_size`, and `max_limit_order_value` under `market_definition`, so any recorded market replays and registers without extra config. See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Full-depth 100 ms stream (`orderbooks/{market}`):** sends an initial `SNAPSHOT` on connect (carrying `p` and `q`), then `DELTA` updates (carrying `p`, signed `q`, and absolute size `c`, with `"0"` deleting a level). On connect, Extended replays the last 1-minute snapshot plus deltas up to live.
- **10 ms BBO stream (`orderbooks/{market}?depth=1`):** sends `SNAPSHOT` messages with best bid and best ask every 10 ms (non-`SNAPSHOT` frames on this stream are ignored).
- **Real-time merge (`ExtendedBookMerger`):**
  - The 100 ms full-depth book is the canonical baseline on every full-book frame.
  - Between 100 ms frames, any BBO frame with `bbo.ts >= full.ts` updates the best bid and/or best ask, removing any full-book levels strictly inside the new BBO (and guarding against crossing the opposite side even when one side is empty) and emitting only changed levels.
  - On the next 100 ms frame, any BBO-overlaid or dirty levels are reconciled against the full book without ghost levels or drift (deeper levels touched by a newer BBO are preserved until full-book timestamps catch up).
- **Periodic snapshots:** every 60 s, the recorder emits a full merged-book `Snapshot` (identically to Avro and NATS) whenever the merger is seeded, so late-joining live consumers and historical replays seed cleanly.
- **Engine depth cap:** the full snapshot carries thousands of levels (~1,461 bids and ~4,512 asks on `BTC-USD` on 2026-12-11). The Engine keeps only levels within `max_book_depth_bps` (200 bps by default) of the midpoint; see [How far a book reaches](../../architecture/venue-book-messages.md#how-far-a-book-reaches).
- **Seeding:** consumers wait for a `Snapshot` (from the subscribe image or 1-minute periodic snapshot) before marking the feed valid (`feed_waits_for_a_snapshot: true`); see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).

### Trades and book alignment

- **Trade rows & non-book filtering:** `publicTrades/{market}` delivers prints with price, quantity, aggressor side (`BUY`/`SELL`), trade ID (`i`), trade type (`TRADE`, `LIQUIDATION`, `DELEVERAGE`), and match timestamp (`T`). All three trade types are archived with `tradeType`, while both live publishing (`ExtendedTradeExtra::is_book_trade`) and replay (`book_trade_type: Some("TRADE")`) filter out `LIQUIDATION` and `DELEVERAGE` so only regular order-book `TRADE` prints reach consumers and signals.
- **Initial backlog skipped:** on subscribe (`seq == 1`), Extended replays a recent trade-history batch. The recorder drops those from more than 2 s before its first connection and skips repeated IDs. Avro and NATS preserve the order of retained trades. The live and replay parsers sort each marked message by increasing trade ID. Older recordings already have that order.
- **Positive price and size only:** prints without a positive price and size are dropped before archiving and live publishing; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trade-vs-book timing:** in the Tokyo recordings of 2026-12-23 and 2026-12-26, trades came first on 83% of 36,681 matched trades. Of the trades that came after the book, only about a quarter did so within 5 ms, and 86% within 100 ms. The simulator's 5 ms book lead therefore misses most of them, and can count such a trade once as a cancel and again as a trade. `trades_lead_the_book` is `false`; see [Handling Leading Trades](../../analysis/leading-trades.md#extended) and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** runs on the recorder's receive time (`receivedTimestampNs`), monotonically clamped per market across its three WebSocket streams and strictly advancing past the previous flushed envelope so live NATS envelopes and Avro replay packets share identical packet boundaries. Each row also preserves `timestampNs` (venue ms timestamp converted to ns, or clamped receive time on 1-minute recorder snapshots), nullable `eventTimestampNs` (envelope `ts` on trades), and `sourceStream` (`full`, `bbo`, or `trades`). See [Timestamps](../../concepts/timestamps.md).
- **Venue time (`supports_venue_time: true`):** check clock stability across the three streams before interpreting fills. See [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **Live-only:** a stopped recorder leaves a gap; only an independent recording can fill it.
- **Sequence continuity check:** on the `full` (`orderbooks/{market}`) stream, the recorder verifies monotonic sequence numbers (`seq == prev + 1`). On a book sequence gap, it emits an empty-snapshot unseed marker and treats the connection as lost (below), so new streams bring a fresh snapshot.
- **Disconnects:** on a websocket error, close frame, or 60 s silence (`DEFAULT_SILENCE_LIMIT`) on any stream, the recorder replaces that market's three streams and [reconnects in process](../../operations/recorder-setup/README.md#reconnects). The three go together because two of them feed one book. The market gets an empty book until its new snapshot arrives. Other markets keep recording. If one market reaches `WS_RECONNECT_LIMIT` reconnects in a row, the whole recorder exits, so that a market never goes unrecorded unnoticed. If Extended refuses a reconnect with HTTP `429` (too many requests), the recorder waits 60 s before the next, so that a one-minute rate limit clears. A `429` at startup exits instead.
- **Trades across a reconnect:** Extended sends each market's last 50 trades on every subscribe. The recorder keeps those it has not recorded yet, so trades missed while disconnected are recovered without repeats. They carry their original venue time but a later receive time. A market with more than 50 trades in the gap still loses the oldest. On 2026-12-29, 50 trades covered 23 s on HYPE in a busy spell and about 13 minutes on BTC.
- **Keepalive:** the recorder sends WebSocket pings every 20 s on all three streams. Extended closes a stream that answers no ping for 16 s, so the recorder opens a market's three streams together, for up to five markets at a time, and starts reading each market once its three are open. An attempt to open a stream that takes over 5 s is dropped and tried once more; if that also stalls, the connection attempt fails: the recorder exits at startup, and otherwise counts it as another reconnect.
- **Feed validity:** a feed goes stale after 30 s without data; see [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 5 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

The 10 ms BBO sometimes beats the trade. An opposing quote that crosses a resting
order can still fill it while a cancel is in flight. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#extended).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `extended_recorder`, run as `monte-recorder-extended.service`. Code: `crates/market_data/src/extended.rs` (recorder, three-stream loop, and live publishing), `crates/market_data/src/extended_merger.rs` (`ExtendedBookMerger`), `crates/market_data/src/replay/extended.rs` (Avro replay), and `crates/venues/src/extended/mod.rs` (naming and market definitions).
- **Subscriptions & keepalive:** three public WebSocket streams per market (`orderbooks/{market}`, `orderbooks/{market}?depth=1`, `publicTrades/{market}`); client pings every 20 s; `User-Agent` header set automatically (required by Extended on both REST and WebSocket).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "extended",
    "binary": "extended_recorder",
    "instruments": [
      { "market": "BTC-USD" },
      { "market": "BTCSPOT-USD" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Read at startup; restart the service to add or remove markets.

- **Strategy `feed_settings` (optional):** Extended books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "EXTENDED.BTCUSDCP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `EXTENDED_WS_URL` | `wss://api.starknet.extended.exchange` | Public WebSocket base URL |
  | `EXTENDED_REST_URL` | `https://api.starknet.extended.exchange` | REST API for `/api/v1/info/markets` lookup at startup |

### Output

```text
MARKET_DATA_ROOT/extended/<market_type>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

- `<market_type>` is `perp` or `spot`; `<symbol>` is the instrument symbol (`BTCUSDCP`, `BTCUSDC`).
- **Schema:** [extended_market_event.avsc](../../../crates/market_data/schemas/extended_market_event.avsc) (one event stream per market, with 1-minute periodic merged-book snapshots).
- **Rows:** use the shared `LevelPayload` union — `Snapshot` (subscribe image, 1-minute merged-book image, or empty unseed marker on a sequence gap), `L2Update` (changed levels from 100 ms delta or 10 ms BBO merge), and `Trade` (including `tradeType`).
- **Backfill:** none; Extended is live-only.

::: details Stream cadence and live lag (measured 2026-12-11)
Measured live against `api.starknet.extended.exchange` on 2026-12-11 during a 7-minute `BTC-USD` mainnet capture:

| Stream | Cadence | Depth | Venue-to-receive lag | Notes |
| --- | --- | --- | --- | --- |
| `orderbooks/BTC-USD` (`full`) | 100 ms | Full (~1,461 bids, ~4,512 asks) | p50 86 ms, p95 130 ms (min 70 ms, max 230 ms) | Initial `SNAPSHOT` + sequential `DELTA` updates (`seq == prev + 1`). |
| `orderbooks/BTC-USD?depth=1` (`bbo`) | 10 ms | Top of book (1 level/side) | p50 76 ms, p95 76 ms (min 68 ms, max 76 ms) | `SNAPSHOT` frames merged into `full` whenever `bbo.ts >= full.ts`. |
| `publicTrades/BTC-USD` (`trades`) | Per match | N/A | ~67 ms typical | 7/9 trades led BBO (+5.6 to +13.2 ms, median +8.9 ms); 2/9 trailed (-0.7 ms, -3.2 ms). |
:::

### Venue documentation

- [Extended API reference](https://api.docs.extended.exchange/)
