# Kraken Market Data

Live-only CRC32-checksummed level-book and trade feed for Kraken spot pairs over WebSocket v2.

| | |
| --- | --- |
| **Products & IDs** | Spot pairs (`KRAKEN.BTCUSD`, `KRAKEN.USDCUSD`) |
| **Book** | CRC32-verified incremental diffs (`book`, depth 500 default) — non-crossed diffs publish live before local `BTreeMap` update + CRC32 (emitting an empty-snapshot unseed marker on mismatch) — plus synthetic removals for displaced levels and 1-minute verified book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade to the book on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **Near per-event (not guaranteed 1:1)** for book (`book` sends unthrottled incremental L2 diffs with no sequence numbers); **Aggregated** for trades (average-priced per trade, batched across taker orders in WebSocket frames). |
| **Same-event correlation** | **No** — book rows have `sourceSequence = null` (Kraken numbers no book messages), trades carry `trade_id`, and no order or match ID links trades to each other or to a book update. |
| **Venue time ⇒ distinct event** | **No** — `book` and `trade` carry separate channel-level microsecond `timestamp`s (book updates follow trades by ~0.2 ms median, up to 22 ms), and synthetic minute images use `receivedTimestampNs`. |
| **Clock** | Replay on `receivedTimestampNs`; venue event time preserved in `timestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for an image, ≤ 60 s; replay ≤ 15 min lookback); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · [Kraken Order Entry](../order-entry/kraken.md) |
| **Units** | Base units only (`lot == "unit"`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **No sequence numbers — CRC32 checksum is the only gap check:** Kraken numbers no book message; the recorder verifies every update's top-10 CRC32 checksum using exact `AssetPairs` precisions, emitting an empty-snapshot unseed marker and resubscribing on any mismatch.
- **Use v2 pair spelling (`BTC/USD`, not `XBT/USD`):** WebSocket v2 rejects `XBT/USD` with `Currency pair not supported` (even though REST `AssetPairs` still reports `XBT` in `altname`/`wsname`).
- **Average trade prices & multi-taker batching:** Kraken documents each trade's price as the trade's average, and one `trade` message may batch trades from different taker orders (up to 17 on BTC).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"pair": "BTC/USD"}` (the WebSocket v2 pair, such as `BTC/USD` or `USDC/USD`). The subscribe must carry the v2 spelling: v2 spells Bitcoin `BTC` and rejects `XBT/USD` with `Currency pair not supported`. REST `AssetPairs` still reports the old spelling in `altname` and `wsname`, but accepts the v2 pair as its `pair` query and keys its answer by it.
- **Instrument ID:** the v2 pair's base then quote (`BTC/USD` → `KRAKEN.BTCUSD`, `USDC/USD` → `KRAKEN.USDCUSD`), defined in `crates/venues/src/kraken.rs`.
- **Validation & precisions:** at startup and whenever the recorded-instruments file changes, the recorder looks each pair up on `AssetPairs` (`KRAKEN_REST_URL`) and refuses unlisted pairs or pairs whose volume is not in base units (`lot` other than `unit`). `pair_decimals` and `lot_decimals` always come from the venue, never the host — the recorder computes the book checksum at those precisions, so a wrong value fails every book message rather than mis-scaling one.
- **Units:** base units only, so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, pair, kind, base, quote, and the two precisions under `market_definition`, so a pair any installation recorded replays and registers; see [Market Definitions](../../architecture/market-definitions.md).
- **No MON market:** Kraken lists none, so measurements below use `USDC/USD`, `BTC/USD`, and `ETH/USD`.

### Book

- **Venue channels:** `book` (depth `500` by default via `KRAKEN_BOOK_DEPTH`: `10`, `25`, `100`, `500`, or `1000`) and `trade` on the public spot WebSocket v2 endpoint (`wss://ws.kraken.com/v2`).
- **Publish-before-CRC32 for non-crossed diffs:** `book` sends one venue snapshot on subscribe, then level changes (one or two levels per message, each the new aggregate quantity at a price, `0` removing it). Snapshots and diffs that touch or cross the cached opposite top-of-book are applied to the local `BTreeMap` and CRC32-verified before publishing. Non-crossed incremental diffs for a synced book are published live to NATS immediately before local `BTreeMap` mutation, checksum-digit formatting, and CRC32 verification; on the rare checksum mismatch, the recorder immediately emits an empty-snapshot unseed marker (live and archived) and resubscribes the pair.
- **Why `KRAKEN_BOOK_DEPTH=500` and no `ticker (bbo)` arbitration** (live WS v2 benchmark on 2026-12-13 across `BTC/USD`, `ETH/USD`, and `USDC/USD`):
  - `ticker` (`event_trigger: "bbo"`) carries the exact same microsecond venue timestamp as `book` (`0.00 ms` delta at p10/p50/p90/p99) and arrives *after* `book` on the same WebSocket even when subscribed first (`book` leads at p50 by `+0.01 ms`, `ticker` leads only `0.1–0.3%`), so arbitrating `ticker` adds bandwidth with zero latency gain.
  - `depth=10` (0.7–1.4 bps BTC, 1.5–2.9 bps ETH), `depth=25` (2.5 bps BTC, 3.2–5.9 bps ETH), and `depth=100` (10.6–17.6 bps BTC, 33.7–39.1 bps ETH) are all much shallower than the Engine's 200 bps `max_book_depth_bps` default while still displacing levels on ~36–40% of BTC/ETH updates. `depth=500` reaches ~454–504 bps on BTC, ~954–1,207 bps on ETH, and 100% of `USDC/USD` (~126b/103a) while halving subscribe snapshot, 1-minute image, and local `BTreeMap` size relative to `1000`.
- **Rate:** about 123 book messages/s on BTC, 112 on ETH, and 4 on USDC (2026-11-11, at depth 1,000).
- **Observed archive book reach** (minute images on 2026-11-11, at depth 1,000 rather than today's default of 500):

  | BTC | ETH | USDC |
  | --- | --- | --- |
  | 1,000 levels/side (~330 bps on bids, ~900 on asks) | 1,000 (~1,500 bps on bids, ~2,050 on asks) | ~115 bids / 110 asks; bids reach near zero and asks pass $2,500,000 |

- **Levels pushed out of depth:** Kraken does not send a removal for a level pushed outside the subscribed depth, so the recorder synthesizes one after applying the update to its local book. `USDC/USD` rests ~100–130 levels so this adds nothing there; `BTC/USD` and `ETH/USD` rest at the subscribed depth, and about 36–40% of messages displace a tail level. A replayed book matches the one the recorder verified.
- **Book images:** Kraken's subscribe snapshot (once verified) and a minute image of the recorder's verified book every minute.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Level 3 & FIX note:** For active market making on Kraken, authenticated L3 (`wss://ws-l3.kraken.com/v2`, per-order `add`/`modify`/`delete` with nanosecond matching-engine timestamps) and Kraken Unified FIX 4.4 (IP-whitelisted institutional onboarding; sticky `SenderCompID` routing, deterministic sequencing, L2/L3 market data, and cancel-on-disconnect) are the next upgrade path beyond public L2 WS v2.

### Trades and book alignment

- **Public trades (`trade`):** subscribed without its snapshot of recent trades (which a reconnect would otherwise archive twice). Each trade is archived as one row with the taker's side, Kraken's trade ID as `tradeId` and `sourceSequence`, and its `ordType`.
- **Average price & batching:** Kraken documents the price as the trade's average, and one message may batch trades from different taker orders. On BTC a third of messages carry more than one trade (up to 17); on ETH and USDC usually one.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`); see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trades lead the book on every pair recorded:** of 439 matched trades across `USDC/USD` (2026-11-11 from 05:29 UTC), `BTC/USD`, and `ETH/USD` (same day from 13:06 UTC), none came after the book change that showed it, and none hit an already-empty level. Book changes followed within 3.4 ms on `USDC/USD`, 22.2 ms on `BTC/USD`, and 6.0 ms on `ETH/USD` (0.2 ms or less at the median).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its book on arrival; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md#kraken).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder's clock when the message arrived). Minute images are stamped when written. Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** the venue's event time is preserved as `timestampNs`. `supports_venue_time` is `true`. In recordings, venue-to-recorder delay runs negative and drifts by tens of milliseconds within an hour, so Kraken's venue clock disagrees with our clock.

## Gaps and Validity

- **Failed checksum:** a message that fails CRC32 verification is not archived. For a synced book, the recorder immediately emits an empty-snapshot unseed marker (both live and archived), resubscribes the pair, and ignores updates until the new snapshot resets the book. Three mismatches with no verified update between them exit the recorder with an error.
- **Seeding:**
  - **Replay** seeds from the newest archived snapshot within 15 minutes before start, then replays events after it, giving a complete book from the first packet from the first recording on (the subscribe snapshot covers the minute before the first minute image).
  - **Live** waits for a book image rather than seeding from level updates, so it is complete within 60 s. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Disconnects & exit conditions:** the recorder exits with an error for systemd to restart it on a `Close` frame, a request Kraken rejects, 15 s with no message (Kraken sends a heartbeat every second), or three book checksum mismatches with no verified update between them. The restart splits the window where data is missing. Kraken is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)).
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

A trade can report an average price. The simulator sees that print and cannot
reconstruct the exact volume executed at each underlying price. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#kraken-spot).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `kraken_recorder` (`crates/market_data/src/kraken/`), run as `monte-recorder-kraken` against `wss://ws.kraken.com/v2`. Subscribes to `book` at `KRAKEN_BOOK_DEPTH` (with snapshot) and `trade` (without snapshot).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "kraken",
    "binary": "kraken_recorder",
    "instruments": [
      { "pair": "BTC/USD" },
      { "pair": "USDC/USD" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Kraken books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "KRAKEN.BTCUSD": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `KRAKEN_WS_URL` | `wss://ws.kraken.com/v2` | Public spot WebSocket v2 endpoint |
  | `KRAKEN_REST_URL` | `https://api.kraken.com` | `AssetPairs` lookup |
  | `KRAKEN_BOOK_DEPTH` | `500` | Subscribed depth: `10`, `25`, `100`, `500`, or `1000` |

### Output

```text
MARKET_DATA_ROOT/kraken/events/<pair>/YYYY/MM/DD/START_STOP.avro
```

- `<pair>` is the WebSocket symbol with `-` for `/`, so `USDC/USD` writes under `USDC-USD` and `BTC/USD` under `BTC-USD`.
- **Schema:** one event stream of Avro OCF segments, schema [kraken_market_event.avsc](../../../crates/market_data/schemas/kraken_market_event.avsc).
- **Segment naming and rotation** are shared with the other public WebSocket recorders; see [Shared Layout](../../reference/market-data-spec/public-feeds.md#shared-layout).

::: details Checksum verification & archived row types
#### Checksum

- **What it covers:** a CRC32 of the 10 best asks from the lowest, then the 10 best bids from the highest, each formatted as price then quantity as sent, without the decimal point and leading zeros.
- **How it is checked:** the recorder keeps the local book and verifies the checksum after each message using a streaming `crc32fast::Hasher`, reading prices and quantities directly from the JSON text rather than a float so the digits match Kraken's. Non-crossed updates publish live before the local book mutation and CRC32 check, emitting an empty-snapshot unseed marker if the check fails.
- **Precisions:** `pair_decimals` and `lot_decimals` read from `AssetPairs` at startup and written into each segment's `market_definition`. Any value with more decimals is rejected.

#### Archived rows

- **`Snapshot`:** Kraken's snapshot on subscribe (once verified), an empty-snapshot unseed marker on a checksum mismatch while synced, and every minute a `Snapshot` imaging the verified book (stamped when written) that replay seeds from.
- **`L2Update`:** a verified update containing its levels as sent, plus a follow-up `L2Update` with synthetic zero-size removals for any levels pushed outside the subscribed depth.
- **`Trade`:** one row per trade, keyed by Kraken's trade ID.
- **Failed checksum:** writes an empty-snapshot unseed marker (when synced) and drops the unverified diff.
:::

### Venue documentation

- [Kraken WebSocket v2 book channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book)
- [Kraken WebSocket v2 trade channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
