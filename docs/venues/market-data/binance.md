# Binance Market Data

Live-only level-book and trade feed for Binance spot and USD-M perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BINANCE.BTCUSDT`) and USD-M perpetuals (`BINANCE.BTCUSDTP`) |
| **Book** | Level diffs (`@depth@100ms`, or Spot SBE `@depth` at 20 ms → 10 ms) seeded from a 1,000-level REST snapshot + 1-minute full book images, overlaid with real-time `@bookTicker` / SBE `@bestBidAsk` and (on USD-M) arbitrated `@depth@0ms`; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Book leads** on spot and on BTC and several other large perpetuals (`@bookTicker` shows the fill first); trades lead on some perpetuals, such as MON — the Engine does not subtract trades from the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): USD-M trades are flagged and leave the book alone, and the recorded book leaves RPI orders out. Spot trades carry no trade type, so whether spot has them is unknown |
| **Per-event updates** | **No** for full book (`@depth@100ms` JSON / 10–20 ms Spot SBE `@depth` are time-conflated; USD-M `@depth@0ms` fast diffs still batch `[U, u]` ranges; `@bookTicker` / SBE `@bestBidAsk` only fire on BBO changes, with server auto-culling on SBE); **Yes** for trades (`@trade` / SBE `Trades` emit one row per fill). |
| **Same-event correlation** | **Partial (book vs. book only)** — book diffs, `@depth@0ms`, and `Bbo` share Binance's book `updateId` (`sourceSequence = u`, plus `firstUpdateId = U` and USD-M `previousFinalUpdateId = pu` on diffs), linking a `Bbo` or fast diff to its containing canonical diff; **No** for trade vs. trade or trade vs. book (`tradeId` and book `updateId` are disjoint, with no order/match ID). |
| **Venue time ⇒ distinct event** | **No** — Spot book rows use publish `E`/`eventTime` (or `receivedTimestampNs` on JSON `@bookTicker` / legacy `@depth20`) while trades use `T`/`transactTime`; USD-M batched diffs carry one `T` for multiple events (and synthetic minute images use `receivedTimestampNs`). |
| **Clock** | Replay on `receivedTimestampNs`; venue `T` and `E` preserved (`supports_venue_time`: **yes** for USD-M perps and spot) |
| **Seeding & backfill** | Seeds from 1-minute book images (live ≤ 60 s, replay ≤ 15 min lookback); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (10 ms book lead) · [Binance Order Entry](../order-entry/binance.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Zero-price `X: NA` trades (USD-M):** ~8 trades/min per symbol arrive with `X: NA` and zero price and size (likely real fills whose price/size Binance withholds). They are archived but dropped by the normalizer so consumers and the simulator never see them.
- **Pre-2026-10-28 recordings used a shallow partial book:** recordings before the diff-stream cutover subscribed to `@depth20@100ms` (20 levels/side, ~1 bp on BTC/ETH perp). On `BINANCE.BTCUSDTP`, one side of the book was empty on ~⅓ of trade rows.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTCUSDT"}`. Spot and USD-M list the same symbols, so `category` is required (`perp` means USD-M quote-margined perpetual).
- **Instrument ID:** spot is the symbol (`BINANCE.BTCUSDT`); a perpetual appends `P` (`BINANCE.BTCUSDTP`), defined in `crates/venues/src/binance.rs` with no exceptions.
- **Validation:** at startup (and on config refresh), the recorder looks each market up on `exchangeInfo` and refuses unlisted symbols or non-quote-margined USD-M contracts.
- **Market definitions:** each segment header carries instrument, category, symbol, base, quote, tick size, and step size under `market_definition`. Older segments fall back to their market directory's sidecar; see [Market Definitions](../../architecture/market-definitions.md).

### Book

| | Spot (JSON) | Spot (SBE) | USD-M (JSON) |
| --- | --- | --- | --- |
| WebSocket | `wss://stream.binance.com:9443` | `wss://stream-sbe.binance.com:9443` (`X-MBX-APIKEY` Ed25519) | `wss://fstream.binance.com/public` |
| Streams | `<symbol>@depth@100ms`, `<symbol>@trade`, `<symbol>@bookTicker` | `<symbol>@depth`, `<symbol>@trade`, `<symbol>@bestBidAsk` | `<symbol>@depth@100ms`, `<symbol>@trade`, `<symbol>@bookTicker`, `<symbol>@depth@0ms` |
| REST snapshot | `https://api.binance.com/api/v3/depth` | `https://api.binance.com/api/v3/depth` | `https://fapi.binance.com/fapi/v1/depth` |

- **Diff depth (`@depth@100ms`, default):** sends levels that changed in the last 100 ms (at most 10 msg/s per market) with absolute quantities (`0` removes the level). A 1,000-level-per-side REST snapshot seeds the book and bridges to the diff stream by update ID.
- **Real-time BBO overlay (`@bookTicker` / SBE `@bestBidAsk`, default on):** archived verbatim as `Bbo` rows and merged over the multi-level book by the shared [`BinanceBookState`](../../../crates/market_data/src/replay/binance_book.rs) normalizer (used by both live publishing and replay). Freshness is gated on Binance's shared monotonic order-book `updateId` (`u`), because Spot JSON `@bookTicker` carries no venue timestamp. Stale BBOs (`u <= latest`) are dropped; older depth frames update L2+ without reverting a fresher BBO; and caught-up depth frames reconcile all overlaid prices back to the canonical raw book so no phantom levels linger.
- **USD-M `@depth@0ms` arbitrated fast path (default on in `diff` mode):** subscribes to the undocumented `<symbol>@depth@0ms` stream alongside canonical `@depth@100ms`. A frame is emitted ahead of `@depth@100ms` when it starts at or before the last update held and ends after it (`pu <= expected_u < u`). The two streams split updates at different IDs, so frames often overlap; quantities are absolute, so applying an overlap is safe. Any `@depth@0ms` gap (`pu > expected_u`) or stall falls back seamlessly to `@depth@100ms` without clearing the book or requesting a REST snapshot. Archived minute images hold only the `@depth@100ms` book, so a replay that starts from one ignores fast frames until `@depth@100ms` catches up to them.
- **Spot SBE (Simple Binary Encoding) binary streams (auto-enabled when `BINANCE_SBE_API_KEY` is set):** connects to `wss://stream-sbe.binance.com:9443` with an Ed25519 API key in `X-MBX-APIKEY` and decodes `stream_1_0.xml` binary frames (`@bestBidAsk` with server-side auto-culling — dropping superseded intermediate BBO updates during bursts so consumers stay at the latest touch — and microsecond `eventTime`, `@depth` at 20 ms → 10 ms, and `@trade`).
- **Minute book images** — In diff mode, the recorder publishes a venue snapshot at startup and after recovering from a lost diff. While in sync, it archives a full book image every UTC minute and publishes a `RecorderBookSnapshot` with the last book receive time. Late subscribers can seed from this image. Valid live feeds skip it unless reseeding, so an older book timestamp does not trigger an out-of-order venue snapshot warning.
- **NATS payload size** — A tagged image with 25,000 levels can exceed the default 1 MB limit. The [NATS server configuration](../../operations/nats-server.md) sets `max_payload` to 8 MB for local and deployed servers.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from minute images, 22:00–22:30 UTC on 2026-10-28; beyond the initial 1,000-level snapshot, counts reflect levels touched by subsequent diffs):

  | | BTC | ETH | MON |
  | --- | --- | --- | --- |
  | **Perp** | 5,900–9,900 levels/side (1,000th ≈ 16 bps; bids near zero) | 4,900–8,700 (1,000th ≈ 47 bps; bids near zero) | 660 bids / 1,000 asks (bids near zero) |
  | **Spot** | 1,100–1,800 (1,000th ≈ 25–130 bps; bids ≈ 4,500 bps) | 1,100–2,000 (1,000th ≈ 80–140 bps; bids ≈ 4,500 bps) | Not recorded |

- **Partial depth (`@depth20@100ms`, legacy / optional):** enabled with `BINANCE_BOOK_STREAM=partial` (and used in all recordings before 2026-10-28). Emits a 20-level venue snapshot up to every 100 ms (~9 msg/s on ETH perp, ~3 msg/s on MON perp on 2026-10-24). Twenty levels cover only ~1 bp on BTC/ETH perp (~$4 on BTCUSDT) and ~90 bps on MON perp.

### Trades and book alignment

- **One message per fill (`@trade`):** carries consecutive per-symbol trade IDs and `m` (buyer is maker → `Sell` aggressor when `true`). We subscribe to `@trade` rather than `@aggTrade` to preserve per-fill timestamps, unbroken trade IDs, and the `X` trade-type field.
- **RPI trades:** on USD-M, `X: RPI` marks a trade that filled a Retail Price Improvement (RPI) order, which the depth streams leave out. It reaches consumers as `PublicTradeUpdate::Rpi`: trade signals see it, the visible book and queues do not change, and it fills only simulated orders [priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades). Only some symbols have them: in seven minutes on 2026-12-27, 11 of 474 `MONUSDT` trades and 2 of 1,845 `DOGEUSDT` trades were RPI, and none on `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XRPUSDT` or `HYPEUSDT`. Recordings from before 2026-10-26 hold no trade type, so their RPI trades replay as ordinary ones.
- **Non-book trade filtering:** apart from RPI trades, only `X: MARKET` trades printed on the book reach consumers (`level_events::is_book_trade_type`, shared by replay and live). `X: NA`, `ADL` (auto-deleveraging), and `INSURANCE_FUND` (insolvency/liquidation closeouts settled outside the public order book) trades are archived and consume a `publisher_sequence` (published as an empty envelope so feeds see no gap), but emit no updates.
  - On USD-M, `X: NA` trades appear ~8 times/min per symbol with `price = 0, size = 0` (some with trade IDs interleaved between fills of one taker order). In the perpetual simulation fixture's minute, 9 of 12,644 trades were zero prints.
  - `ADL` and `INSURANCE_FUND` are documented for options and have not appeared on USD-M.
- **The book leads on most volume:** `@bookTicker` shows most spot and BTC perpetual trades before they arrive, so the Engine does not subtract them again. Some perpetuals differ: on MON, 99% of matched trades come first. Others change by day, such as ETH, so the setting stays off for the whole venue. See the [December 2026 recheck](../../analysis/leading-trades.md#december-2026-recheck). Monte's own recordings from before 2026-12-13, and any made with `BINANCE_BOOK_TICKER=false`, have no `@bookTicker`, and trades lead. Set `trades_lead_the_book: true` in `feed_settings` to replay them. This changes only the Engine's book: the simulator keeps its 10 ms book lead. The setting covers a whole run, so split a date range that spans 2026-12-13 into two runs. [Tardis](tardis.md) recordings can include `book_ticker` before that date. See [Handling Leading Trades](../../analysis/leading-trades.md#binance-exact-batch-examples).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** `T` (trade/transaction time) is archived as `timestampNs` and `E` (event publish time) as `eventTimestampNs`. Observed `E - T`:
  - Trades: p50 1 ms / p99 28 ms on spot; p50 0 ms / p99 6 ms on USD-M.
  - USD-M partial depth: p50 2 ms / p99 22 ms.
- **Spot partial book exception:** spot `@depth20@100ms` carries no venue timestamp, so `timestampNs` falls back to `receivedTimestampNs` and the simulator uses the preceding venue time when available; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **Lost diff:** if an incoming diff breaks the update-ID sequence, the recorder archives and publishes an **empty `Snapshot`** (unseeding consumers rather than leaving a stale book), buffers subsequent diffs, and fetches a new REST snapshot (retrying from 0.5 s up to 30 s backoff) until one bridges the buffered diffs.
- **Seeding:**
  - **Replay** seeds from the newest archived `Snapshot` within 15 minutes before the requested start (`replay::binance`) and replays events forward, giving a complete book from the first packet.
  - **Live** waits for a `Snapshot` (arriving at least every 60 s) before marking the feed valid. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Partial stream gaps:** on `@depth20@100ms`, a `previousFinalUpdateId` mismatch indicates a dropped frame, but no resync is needed because the next message is a full image.
- **Disconnects & backfill:** Binance is live-only with no backfill. The recorder [reconnects in process](../../operations/recorder-setup/README.md#reconnects) when the venue closes or resets the connection (or sends `serverShutdown` on Spot SBE): it unseeds every book with an empty `Snapshot`, resubscribes every market, re-seeds each diff-depth book from a new REST snapshot, and keeps writing the open segments. It pings every 20 s and also treats a connection as lost when it goes silent without closing: no frame of any kind for 60 s, or no data message for 120 s while pongs still arrive.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

### Recording history

| Before | Difference in archived segments |
| --- | --- |
| **2026-10-28** | Recorded `@depth20@100ms` (20-level partial snapshots) instead of `@depth@100ms` diffs. |
| **2026-10-26** | Trade records had no `tradeType` (`X`) field. Replay drops non-positive price/size prints (`level_events::is_print`), which filters out `X: NA` trades, though any hypothetical `ADL`/`INSURANCE_FUND` print with positive price/size would replay as a normal print. |

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 10 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained book reductions as
cancels, estimating how much canceled size was ahead. A trade within the lead that
explains the reduction replaces that estimate.

The model reads partial depth as images until the first diff. A price can appear and
trade between images, leaving a simulated order first in line. Spot partial images
lack venue timestamps and generally inherit the preceding venue time. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#binance-spot-and-perpetual).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `binance_recorder` (`crates/market_data/src/binance/`), run as one systemd unit per category (`monte-recorder-binance-spot` and `monte-recorder-binance-perp`). A unit with `BINANCE_CATEGORY` set refuses entries of the other category.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "binance-perp",
    "binary": "binance_recorder",
    "extra_env": {
      "BINANCE_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTCUSDT" },
      { "category": "perp", "symbol": "ETHUSDT" }
    ]
  }
  ```

  For spot, use `"name": "binance-spot"`, `"BINANCE_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Binance books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "BINANCE.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BINANCE_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `BINANCE_BOOK_STREAM` | `diff` | `diff` (`@depth@100ms`) or `partial` (`@depth20@100ms`) |
  | `BINANCE_DEPTH_SNAPSHOT_LIMIT` | `1000` | Levels per side for diff-stream REST snapshots |
  | `BINANCE_DEPTH_LEVELS` | `20` | Levels per side for `partial` stream |
  | `BINANCE_DEPTH_INTERVAL` | `100ms` | Depth stream push interval |
  | `BINANCE_BOOK_TICKER` | `true` | Subscribe to `<symbol>@bookTicker` (or SBE `<symbol>@bestBidAsk`) and overlay real-time BBO over the multi-level book |
  | `BINANCE_USDM_FAST_DEPTH` | `true` | Subscribe to USD-M `<symbol>@depth@0ms` as an arbitrated fast path alongside `@depth@100ms` in `diff` mode |
  | `BINANCE_SPOT_SBE` | *(auto)* | `true`/`false` to force Spot SBE binary streams; defaults to `true` when `BINANCE_SBE_API_KEY` is set |
  | `BINANCE_SBE_API_KEY` | *(none)* | Ed25519 API key sent in `X-MBX-APIKEY` for Spot SBE streams (no special permissions needed; falls back to `BINANCE_API_KEY` when `BINANCE_SPOT_SBE=true`) |
  | `BINANCE_SPOT_SBE_WS_URL` | `wss://stream-sbe.binance.com:9443` | Spot SBE WebSocket URL |
  | `BINANCE_SPOT_WS_URL` | `wss://stream.binance.com:9443` | Spot JSON WebSocket URL |
  | `BINANCE_USDM_WS_URL` | `wss://fstream.binance.com/public` | USD-M WebSocket URL (`BINANCE_PERP_WS_URL` alias) |
  | `BINANCE_WS_URL` | *(none)* | Fallback for both WebSocket URLs |
  | `BINANCE_SPOT_REST_URL` | `https://api.binance.com` | Spot `exchangeInfo` and depth snapshots |
  | `BINANCE_USDM_REST_URL` | `https://fapi.binance.com` | USD-M `exchangeInfo` and depth snapshots |

### Output

```text
MARKET_DATA_ROOT/binance/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

- `<category>` is `spot` or `usdm` (a `perp` entry records under `usdm`).
- **Schema:** [binance_market_event.avsc](../../../crates/market_data/schemas/binance_market_event.avsc).
- **Archiving principle:** every parseable message and field is archived verbatim (only three reconstructible fields are dropped), and any newly observed Binance field is logged once per category/stream rather than silently ignored. Normalization happens in the shared replay/live normalizer.

::: details Diff-stream sequencing & archive rows
The recorder joins diffs to the REST snapshot per Binance's local-book algorithm ([spot](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams), [USD-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)), implemented in `binance::book_sync`:

| | Spot | USD-M |
| --- | --- | --- |
| Diffs already covered by snapshot | `u <= lastUpdateId` | `u <= lastUpdateId` |
| First diff applied | `U <= lastUpdateId + 1` and `u > lastUpdateId` | `U <= lastUpdateId <= u` |
| Each subsequent diff | `U <= previous u + 1` | `pu == previous u` |

Rows written by `binance::diff_book` (diffs before the first bridged snapshot or already covered by it are not archived):

| Record | Payload | `sourceSequence` | `receivedTimestampNs` |
| --- | --- | --- | --- |
| Bridged REST snapshot | `Snapshot` (snapshot levels) | `lastUpdateId` | Acceptance time |
| Buffered diffs following snapshot | `L2Update` | `u` | Snapshot acceptance time (so they replay in its packet; own `E`/`T` preserved) |
| Subsequent in-sync diff | `L2Update` | `u` | Arrival time |
| Lost diff | `Snapshot` (empty) | `null` | Arrival time of diff revealing the gap |
| Round UTC minute while in sync | `Snapshot` (full local book) | Latest `u` | Write time |
:::

::: details Wire field tables (`@trade`, `@depth@100ms`, `@depth20@100ms`, `@aggTrade`)
Combined streams (`/stream?streams=...`) wrap each message as `{"stream": "<name>", "data": {...}}`. Observed values below come from 150 s of `BTCUSDT`, `ETHUSDT`, and `SOLUSDT` recorded on 2026-10-26 (Binance does not document USD-M `@trade`, and documents `X` only for options).

#### Trade fields (`@trade`)

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type | Always `trade` | Dropped (implied by `eventType`) |
| `E` | yes | yes | Event time (publish) | `E - T` p50 1 ms / p99 28 ms (spot); p50 0 ms / p99 6 ms (USD-M) | Archived as `eventTimestampNs` |
| `T` | yes | yes | Trade time | | Archived as `timestampNs` |
| `s` | yes | yes | Symbol | | Archived as `symbol` |
| `t` | yes | yes | Trade ID (consecutive per symbol) | | Archived as `sourceSequence` and `tradeId` |
| `p` | yes | yes | Price | `0` on every `X: NA` trade | Archived as `price` |
| `q` | yes | yes | Quantity | `0` on every `X: NA` trade | Archived as `size` |
| `m` | yes | yes | Buyer is maker | | Archived as `buyerIsMaker` and aggressor `side` (`Sell` when `true`) |
| `M` | yes | no | Documented as "Ignore" | Always `true` | Archived as `ignore` |
| `X` | no | yes | Trade type | `MARKET`, `RPI` or `NA` | Archived as `tradeType`; other values than `MARKET` and `RPI` normalize to no updates |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

#### Diff depth fields (`@depth@100ms`)

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type (`depthUpdate`) | Dropped |
| `E` | yes | yes | Event time | Archived as `eventTimestampNs` (and `timestampNs` if `T` missing) |
| `T` | no | yes | Transaction time | Archived as `timestampNs` |
| `s`, `ps` | `s` | both | Symbol, pair | Dropped (taken from stream name) |
| `U` | yes | yes | First update ID in diff | Archived as `firstUpdateId` |
| `u` | yes | yes | Final update ID in diff | Archived as `sourceSequence` |
| `pu` | no | yes | Previous diff's `u` | Archived as `previousFinalUpdateId` |
| `b`, `a` | yes | yes | `[price, quantity]` changes | Archived as `payload.changes`, bids then asks |
| `st` | no | yes | Undocumented | Archived as `st` |

#### Partial depth fields (`@depth20@100ms`, legacy / optional)

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `lastUpdateId` | yes | no | Snapshot update ID | | Archived as `sourceSequence` |
| `bids`, `asks` | yes | no | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `e` | no | yes | Event type | Always `depthUpdate` | Dropped |
| `E` | no | yes | Event time | `E - T` p50 2 ms / p99 22 ms | Archived as `eventTimestampNs` (and `timestampNs` if `T` missing) |
| `T` | no | yes | Transaction time | | Archived as `timestampNs` |
| `s` | no | yes | Symbol | | Dropped (taken from stream name) |
| `ps` | no | yes | Pair | Always equals `s` | Dropped |
| `U` | no | yes | First update ID covered | | Archived as `firstUpdateId` (and `sourceSequence` if `u` missing) |
| `u` | no | yes | Last update ID covered | | Archived as `sourceSequence` |
| `pu` | no | yes | Previous message's `u` | Equal to prior `u` in all 4,272 messages checked | Archived as `previousFinalUpdateId` |
| `b`, `a` | no | yes | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

#### Aggregate trades (`@aggTrade`, not subscribed)

Kept for comparison only. Merges one taker order's fills at one price into a single message (served from `wss://fstream.binance.com/market` on USD-M). Over 90 s it carried ⅓–⅛ as many messages as `@trade` on USD-M and ⅕–⅙ on spot; every `q` equaled the sum of `@trade` fills, `nq` always equaled `q`, and no `X: NA` trade contributed.

| Field | Spot | USD-M | Meaning |
| --- | --- | --- | --- |
| `e`, `E`, `s`, `p`, `T`, `m` | yes | yes | Same as `@trade` |
| `a` | yes | yes | Aggregate trade ID |
| `q` | yes | yes | Total quantity |
| `f`, `l` | yes | yes | First and last `@trade` IDs merged |
| `nq` | no | yes | `q` excluding RPI (Retail Price Improvement) fills (from 2025-12-31) |
| `M` | yes | no | Same as `@trade` |
| `st` | no | yes | Same as `@trade` |
:::

### Venue documentation

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance USD-M Futures: managing a local order book](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [Binance USD-M Futures partial book depth streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams)
