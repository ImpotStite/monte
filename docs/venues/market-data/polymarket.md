# Polymarket Market Data

Live-only level-book and trade feed for Polymarket CLOB prediction-market outcome tokens (ERC-1155 shares quoted in USDC with prices in `(0, 1)`). Binary outcome shares pay 1 USDC if the outcome occurs and 0 USDC otherwise, so prices in `(0, 1)` act as implied probabilities and complementary `Yes`/`No` (or `Up`/`Down`) books mirror each other at `1 - p`. That structure drives several quirks below: matching on one outcome cross-emits sibling updates for the other, near-certain outcomes (`0.01`/`0.99`) legitimately leave one side of the book empty, and percentage-based (bps) depth capping would discard most of a low-probability book.

| | |
| --- | --- |
| **Products & IDs** | Binary and categorical prediction-market outcome tokens (`POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, e.g. `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172`) |
| **Book** | Full `book` snapshots (on subscribe and after trade matches) plus BBO-verified `price_change` deltas and 1-minute book images; **uncapped** (`caps_book_depth == false`) |
| **Trades vs. book** | **Book leads** (`trades_lead_the_book == false`) — `last_trade_price` trails the matching book update by ~22 ms median. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **Event-driven (not fixed-interval conflated)** — `price_change` fires per book change (multi-frame same-timestamp sweeps are coalesced by the recorder into one `L2Update`), `book` fires after trade matches, and `last_trade_price` fires per trade. |
| **Same-event correlation** | **Partial (trades only)** — `last_trade_price` archives `transaction_hash` as `tradeId` (grouping prints settled in one tx); no venue sequence or shared ID links `price_change`/`book` updates to `last_trade_price`. |
| **Venue time ⇒ distinct event** | **No** — `last_trade_price` carries its post-match publish `timestamp` (~24 ms median after the matching book update's `timestamp`), and synthetic minute images use `receivedTimestampNs`. |
| **Clock** | Replay on `receivedTimestampNs`; millisecond venue `timestamp` in `timestampNs` (`venue_timestamp_ns` on replay; `supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe/post-match snapshots and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | Simulatable (`QueueModel::Levels`, 50 ms book lead) · [Polymarket Order Entry](../order-entry/polymarket.md) |
| **Units** | Base units (outcome shares in `BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding `token_id` entries to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Multi-frame sweeps & NEX sequencing:** Polymarket splits multi-level crossing sweeps across consecutive same-timestamp `price_change` frames that all carry the *final* post-match BBO (and can transiently lock the book — `best_bid == best_ask` — mid-sweep). The recorder validates NEX `(epoch, seq)` per token, buffers same-timestamp frames until `LocalBook` is uncrossed and matches the reported BBO, and resyncs via `unsubscribe` + `subscribe` when a `price_change` reveals a gap or publisher restart, or when BBO verification fails or times out after 500 ms. A `book` from a new epoch replaces the book immediately.
- **Dynamic tick sizes:** Polymarket shifts a market's tick size live (e.g. `0.01` → `0.001` near `0.04` / `0.96`). Float prices flow through without rescaling, and the active tick size is archived on every row in `tickSize`.
- **Quiet long-dated markets:** Slow event markets can go > 30 s without book activity; live strategies consuming them should raise `feed_settings.<instrument>.max_feed_silence_seconds` ([Silent feeds](../../architecture/feed-validity.md#silent-feeds)).
- **Live-only:** Polymarket cannot be backfilled — a stopped recorder leaves a permanent gap.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"token_id": "<clob_token_id>"}` (the decimal ERC-1155 token ID string, 1–78 ASCII digits, also called `asset_id` on the WebSocket). An optional `"comment"` string is ignored by the recorder and helpful for readability.
- **Instrument ID:** `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, defined in `crates/venues/src/polymarket.rs`:
  - `<SLUG>`: `market_slug` uppercased, keeping ASCII alphanumerics and dashes (collapsing repeated/edge dashes), max 32 chars;
  - `<OUTCOME>`: token `outcome` sanitized the same way (spaces mapped to `-`), max 12 chars;
  - `<HASH8>`: first 8 uppercase hex chars of `SHA-256(token_id)`.
  - Example: `btc-updown-5m-1796977800` (`Up`) → `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172`.
  - The 8-char hex suffix keeps symbols bounded (≤ 54 chars) and collision-free across truncated slugs; `monte_core::is_perp_symbol` and `is_perp_instrument` also explicitly return `false` for `POLYMARKET`.
- **Validation:** at startup and on config refresh, the recorder resolves each `token_id` via `GET /book?token_id=<token_id>` and deduplicated `GET /markets/<condition_id>` against `POLYMARKET_REST_URL` (`https://clob.polymarket.com`). It refuses non-numeric or duplicate token IDs, missing/closed/archived markets, and markets with `enable_order_book == false`.
- **Units:** prices are USDC per outcome share in `(0, 1)` and quantities are outcome shares; `POLYMARKET` is in `BASE_UNIT_VENUES` and needs no `instrument-metadata.json` entry.
- **Market definitions:** each segment header carries `schema_version`, `instrument`, `token_id`, `condition_id`, `kind` (`"prediction"`), `market_slug`, `outcome`, `quote` (`"USDC"`), `tick_size`, `min_order_size`, and `neg_risk` (true for mutually exclusive multi-outcome markets where one outcome's `No` share converts into `Yes` shares of the others) under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoint & subscription:** public CLOB market WebSocket (`wss://ws-subscriptions-clob.polymarket.com/ws/market`) subscribing with `{"assets_ids": [...], "type": "market"}` (`custom_feature_enabled` omitted / `false`; unsolicited `best_bid_ask`, `new_market`, and `market_resolved` frames are ignored cleanly).
- **Snapshots (`book`):** initial subscribe replies arrive as a JSON array of `book` objects; post-match snapshots arrive as single objects. Wire bids arrive ascending and asks descending; the recorder canonicalizes them through `LocalBook` (bids descending, asks ascending, zero sizes dropped) and archives `hash` in `bookHash` and `tick_size` in `tickSize`.
- **Incremental level updates (`price_change`):** each entry carries an absolute level size (`0` removes the level) plus the post-change `best_bid` and `best_ask`. Polymarket emits `price_change` entries for **both** sibling outcome tokens (`Yes`/`No` or `Up`/`Down`) of a condition even when only one is subscribed; the recorder filters strictly to subscribed `token_id`s.
- **Rate:** about 400 to 660 book messages/s on active 5-minute crypto markets.
- **Sweep coalescing:** consecutive same-timestamp `price_change` frames (~25–160 µs apart) are buffered until `LocalBook` is uncrossed and matches the reported BBO (or a following `book` snapshot supersedes them), then archived and published atomically.
- **Dynamic tick sizes & one-sided books:** active tick size is seeded from `MarketDefinition.tick_size`, updated on `book.tick_size` and `tick_size_change.new_tick_size`, and archived in every row's `tickSize`. Near `0.01` or `0.99`, one side of a binary book can legitimately empty out; the recorder preserves one-sided books cleanly.
- **Minute book images & depth cap:** every UTC minute, the recorder archives a full `Snapshot` row (`timestampNs == receivedTimestampNs`, so `venue_timestamp_ns` is `None`); live minute images keep the last real book receive time so frozen books do not mask feed-silence detection. Depth capping is disabled (`caps_book_depth == false`) because `(0, 1)` prices have ~100–1,000 levels total and bps capping near low probabilities would discard most of the book.

### Trades and book alignment

- **Public trades (`last_trade_price`):** emits one trade per frame with aggressor `side` (`"BUY"` lifts the ask, `"SELL"` hits the bid; normalized via `ArchivedTradeSide::Aggressor`), `price`, `size`, `fee_rate_bps`, `timestamp`, and `transaction_hash` (archived in `tradeId`).
- **Fees:** taker fees are market-dependent and nonlinear in price (`C * p * feeRate * (p * (1 - p))^exponent`, where `C` is outcome shares and `p` is price in `(0, 1)`). Raw `fee_rate_bps` is preserved in `TradePayload.feeRateBps`, and `crates/venues/src/fees.rs` returns `None` for `POLYMARKET`.
- **Book leads trades:** on the checked-in 95.7 s test recording of `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` (2026-12-11 08:31–08:32 UTC, 376 live trades), 356 of 376 trades (94.7%) had an exact passive level reduction on the book *before* `last_trade_price` arrived (median `trade_rx - book_rx = 21.6 ms`, median `trade_ts - book_ts = 24.0 ms`), and zero had an immediate exact reduction after arrival; see [Handling Leading Trades](../../analysis/leading-trades.md#polymarket).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `false` for `POLYMARKET`.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Venue timestamps:** `timestampNs` stores Polymarket's millisecond `timestamp` converted to nanoseconds (exposed as `venue_timestamp_ns` on replay; `None` on synthetic minute images and timeout unseed markers).
- **`supports_venue_time`:** `true` (`last_trade_price.timestamp` reflects post-match publish time ~24 ms after the book update rather than matching-engine time); see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

Observed `receivedTimestampNs - timestampNs` latencies on the checked-in test recording:

| Event type | Count | p10 (ms) | p50 (ms) | p90 (ms) | p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Venue `book` snapshot | 524 | 10.8 | 38.6 | 124.0 | 177.7 |
| `price_change` (`L2Update`) | 62,719 | 7.5 | 37.9 | 167.9 | 232.5 |
| `last_trade_price` (`Trade`) | 376 | 8.9 | 36.5 | 108.6 | 154.7 |

## Gaps and Validity

- **NEX `epoch`/`seq` sequencing & BBO verification:** since NEX (Dec 14, 2026), `book` and `price_changes[]` carry a per-market `(epoch, seq)` cursor (mirrored across `YES`/`NO` outcomes; wire `hash` becomes `""` on Dec 29, 2026 and is archived as Avro `null` in `bookHash`). The recorder tracks `(epoch, seq)` per token — ignoring stale same-epoch snapshots (including while resyncing) and duplicate `seq <= cursor`, adopting the first sequenced update after an unsequenced cached snapshot, and immediately unseeding + resubscribing (`unsubscribe` then `subscribe`) when a `price_change` entry reveals a sequence gap or `epoch` change (publisher restart). A full `book` from a new epoch directly replaces the book and cursor. It ignores in-flight snapshots until it sends that resubscription. In addition, it verifies on every coalesced `price_change` batch (with a 500 ms pending timeout) that `LocalBook` is uncrossed and matches reported `best_bid`/`best_ask`. Three consecutive mismatch/gap resync failures without an intervening verified update exit the recorder so systemd restarts it (expected `epoch` restarts do not count toward this strike limit).
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` (snapshots arrive on subscribe, after trade matches, and every minute).
- **Keepalive & silence:** sends text `"PING"` every 10 s and expects `"PONG"`. Any WebSocket error, EOF, `Close` frame, or 30 s without any incoming frame exits with an error so systemd restarts it and any recording gap shows in the segment filenames.
- **Disconnects & backfill:** live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 50 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

The book usually shrinks before `last_trade_price` arrives. Its timestamp reflects
publication after the match, so switching clocks can still leave the print behind
the book. See [Level-Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `polymarket_recorder` (`crates/market_data/src/polymarket/`), run as one systemd unit (`monte-recorder-polymarket.service`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "polymarket",
    "binary": "polymarket_recorder",
    "instruments": [
      {
        "token_id": "680365523289402212777539161929193033256950430613224179496882687630311948288",
        "comment": "btc-updown-5m-1796977800 Up"
      }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding tokens hot-reloads within 60 s via `{"assets_ids": [...], "operation": "subscribe"}`.

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `POLYMARKET_WS_URL` | `wss://ws-subscriptions-clob.polymarket.com/ws/market` | Optional WebSocket override |
  | `POLYMARKET_REST_URL` | `https://clob.polymarket.com` | Optional CLOB REST override |
  | `INITIAL_LOOKBACK_SECONDS` | `5` | Guard window against stale trade prints on subscribe |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`, `RUN_SECONDS`, `MARKET_DATA_BUSY_POLL`, `MARKET_DATA_PIN_CPU`.

### Output

```text
MARKET_DATA_ROOT/polymarket/events/<token_id>/YYYY/MM/DD/<start>_<end>.avro
```

- Example: `polymarket/events/680365523289402212777539161929193033256950430613224179496882687630311948288/2026/12/11/1796977860579569000_1796977890572629000.avro`.
- **Schema:** [polymarket_market_event.avsc](../../../crates/market_data/schemas/polymarket_market_event.avsc), replayed via `crates/market_data/src/replay/polymarket.rs` and the shared `level_archive` reader.
- **Public venue docs:** [Polymarket CLOB WebSocket market channel](https://docs.polymarket.com/developers/CLOB/websocket/market-channel) · [Polymarket CLOB REST API](https://docs.polymarket.com/developers/CLOB/introduction).

::: details Transport benchmark (`custom_feature_enabled`, 2026-12-11)
Polymarket's only WebSocket transport toggle is `custom_feature_enabled`, which adds size-less `best_bid_ask` frames plus global `new_market` and `market_resolved` broadcasts. Measured side by side over 15 seconds on `btc-updown-5m-1797015900` (`Up`, 2026-12-11):

| Subscription mode | Wire bytes (15 s) | `book` (p50 rx-ts) | `price_change` (p50 rx-ts) | `last_trade_price` (p50 rx-ts) | Extra frames |
| --- | ---: | ---: | ---: | ---: | --- |
| `custom_feature_enabled: false` (chosen) | 3,788,202 | 72 (36.4 ms) | 5,929 (31.9 ms) | 29 (27.6 ms) | none |
| `custom_feature_enabled: true` | 4,173,159 (+10.2%) | 72 (37.7 ms) | 5,922 (33.0 ms) | 29 (31.1 ms) | 100 `best_bid_ask`, 73 global `new_market` |

`best_bid_ask` arrived only 0.27 ms earlier at median than the matching same-timestamp `price_change` (`n = 73`, p10 = −7.11 ms, p90 = 0.00 ms) while omitting top-of-book quantities and adding 10.2% wire volume. Leaving `custom_feature_enabled: false` gives full L2 depth and sizes with no meaningful latency penalty.
:::
