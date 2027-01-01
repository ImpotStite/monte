# OKX Market Data

Live-only incremental level-book and trade feed for OKX spot and perpetual futures (which OKX calls "perpetual swaps").

| | |
| --- | --- |
| **Products & IDs** | Spot (`OKX.MONUSDT`) and perpetual swaps (`OKX.MONUSDTP`, `OKX.XAUUSDTP`) |
| **Book** | Incremental diffs (`books`, 400 levels/side on subscribe, ~100 ms updates) with 10 ms `bbo-tbt` (tick-by-tick BBO) arbitrated over the touch; optional VIP 10 ms `books50-l2-tbt` / `books-l2-tbt` via WS login; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade except RPI prints to the book on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): flagged on spot and swaps, and the recorded book leaves RPI orders out |
| **Per-event updates** | **No** for book (`bbo-tbt` batches top-of-book every 10 ms, `books` batches 400-level diffs every ~100 ms, and VIP `*-l2-tbt` batches every 10 ms); **Yes** for trades (`trades` emits one row per fill, with optional `count` when OKX aggregates fills). |
| **Same-event correlation** | **Partial (book vs. book only)** — `bbo-tbt` and `books` share `seqId` in `sourceSequence` (new rows retain `prevSeqId` as `previousFinalUpdateId` when present and the triggering channel as `sourceChannel`, and `seqId` marks a 10/100 ms batch-end state); **No** for trade vs. trade or trade vs. book (`sourceSequence = null` on trades, with no order/match ID). |
| **Venue time ⇒ distinct event** | **No** — 10 ms `bbo-tbt` and ~100 ms `books` updates carry one `ts` per batch, so a fill's trade `ts`, `bbo-tbt` `ts`, and `books` `ts` routinely differ. |
| **Clock** | Replay on `receivedTimestampNs`; venue event time preserved in `timestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from `LEVEL_UPDATES_TO_SEED` level updates (no periodic images); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · [OKX Order Entry](../order-entry/okx.md) |
| **Units** | Spot in base units; **swaps in contracts** scaled via `instrument-metadata.json` |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Swap sizes are contracts:** replay and live scale `OKX.*P` sizes exclusively via `instrument-metadata.json`. The recorder refuses any swap whose contract value is missing from or differs from `instrument-metadata.json` — add or fix the entry first.
- **No periodic book images:** `books` sends a single 400-level snapshot on subscribe and no later images. Consumers joining between recorder restarts build the book from level updates (`LEVEL_UPDATES_TO_SEED`), so quiet markets take longer to seed and start with less depth.
- **RPI prints leave the visible book alone:** no recorded channel shows Retail Price Improvement (RPI) orders, which can rest past the opposite best price. A trade that filled one (`source: "1"`, archived as `rpi`) reaches trade signals in live trading and replay, but leaves visible depth unchanged. In simulation it [fills only orders priced better than it](../../concepts/simulator-fill-model/level-venues.md#off-book-trades) and clears the queue ahead of them. Recorders built before 2026-12-27 did not archive the flag, and their trades retain normal book impact.
- **Pre-2026-07-04 recordings used `books5`:** 5-level venue snapshots on every message rather than 400-level incremental `books`.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"inst_id": "MON-USDT"}` for spot or `{"inst_id": "MON-USDT-SWAP"}` for a perpetual swap. The kind comes from the ID (`-SWAP` is OKX's name for a perpetual).
- **Instrument ID:** base and quote, plus `P` for a swap, where a swap's base is the currency its contract is valued in (`XAU-USDT-SWAP` → `OKX.XAUUSDTP`), defined in `crates/venues/src/okx.rs` with no exceptions.
- **Validation:** at startup and whenever the recorded-instruments file changes, the recorder looks each instrument up on `/api/v5/public/instruments` (`OKX_REST_URL`) and refuses unlisted instruments, inverse swaps (base-settled / coin-margined swaps rather than quote-settled USDT/USDC swaps), or IDs that do not spell their base and quote.
- **Units:** spot sizes are in base units and need no metadata entry. Swap sizes are contracts: replay and live consumers scale them by the instrument's `instrument-metadata.json` multiplier (e.g. on `OKX.BTCUSDTP`, `5 contracts × 0.01 = 0.05 BTC`), and by nothing else. The recorder refuses a swap whose contract value has no entry there or differs from it.
- **Market definitions:** each segment header carries instrument, instrument ID, kind, base, quote, tick and lot size, and a swap's contract value under `market_definition`. Older segments name their market through their market directory's sidecar; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue channels:** `books`, `bbo-tbt`, and `trades` on `wss://ws.okx.com/ws/v5/public`.
- **Fast/deep WebSocket split:** in default `books` mode, fast channels (`bbo-tbt` and `trades`) run on a dedicated WebSocket connection separate from the 400-level `books` channel, and the event loop polls the fast socket ahead of the deep socket with bounded fairness. This prevents 400-level venue snapshots and gap-resubscribe bursts from causing TCP head-of-line blocking on 10 ms touch and trade updates. Non-default channels (`books5`, standalone `bbo-tbt`, `books50-l2-tbt`, `books-l2-tbt`) use a single connection.
- **Incremental diffs + 10 ms BBO arbitration (`books` + `bbo-tbt`):** `books` sends one venue snapshot of 400 levels per side on subscribe, then level changes about every 100 ms (~10 book messages/s on ETH swap and 3 on MON swap on 2026-10-24). By default (`OKX_BOOK_CHANNEL=books`), the recorder also subscribes to public `bbo-tbt` (10 ms tick-by-tick, 1-level touch in the same `seqId` space) and arbitrates fresher `bbo-tbt` updates onto the merged book between `books` updates, reconciling every touched level back to `books` with zero drift whenever `books` catches up (`seqId >= last_bbo_seq`). On a `books` `prevSeqId` gap, it emits an empty book snapshot unseed marker and resubscribes `books` on the deep connection for a fresh venue snapshot (exiting after 3 consecutive gaps so systemd restarts it).
- **VIP 10 ms depth channels (`books50-l2-tbt`, `books-l2-tbt`):** setting `OKX_BOOK_CHANNEL` to `books50-l2-tbt` (VIP4+, 50 levels) or `books-l2-tbt` (VIP5+, 400 levels) authenticates the WebSocket with `op: "login"` using `OKX_API_KEY`, `OKX_API_SECRET`, and `OKX_API_PASSPHRASE` before subscribing, skips `bbo-tbt` arbitration because the depth stream already runs at 10 ms, and validates `prevSeqId` continuity with the same empty book snapshot unseed + resubscribe recovery on gaps.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default), so MON books are much shallower than OKX sends; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from the venue snapshot of the recorder's last subscribe, 2026-10-24):

  | | BTC | ETH | MON |
  | --- | --- | --- | --- |
  | **Swap** | 400 levels/side (~7 bps) | 400 (~17 bps) | 400 (~2,100–2,800 bps) |
  | **Spot** | 400 (~16–21 bps) | 400 (~32–37 bps) | 340–400 (~4,500–9,500 bps) |

### Trades and book alignment

- **Public trades (`trades`):** messages carry several trades each. Trades without a positive price and size are archived but dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trades lead the book:** all 399 matched spot `BTC-USDT` trades came before the book change that showed them, and 3,264 of 3,545 swap ones did, with book changes following within ~100 ms. The other 281 swap matches came 250 ms apart at the median — too slow to be the book leading rather than a cancel and a later trade at the same price.
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its book on arrival; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md#okx-exact-batch-examples).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder's clock when the message arrived). Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** the venue's event time is preserved as `timestampNs`. `supports_venue_time` is `true` for both spot and perpetual swaps; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **Seeding:** with no image after the subscribe snapshot, replay and live both build the book from level updates and mark the feed valid after `LEVEL_UPDATES_TO_SEED` updates. On the fixture feeds that takes under a second; a quiet market takes longer and arrives with less depth. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Disconnects & backfill:** OKX is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)). When either connection closes, fails, or is silent for 60 s, the recorder drops both and [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `Snapshot`, resubscribes every market for a new venue snapshot, and writes on into the open segments. Trades during the gap are lost.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

### Recording history

| Before | Difference in archived segments |
| --- | --- |
| **2026-07-04** | Recorded `books5` (a 5-level-per-side venue snapshot on every message) instead of 400-level incremental `books`. The exchange simulator reads those recordings as images. |

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

Older `books5` recordings provide only five levels per side as images. Orders beyond
that depth have no observed queue position until their price comes into view. See
[Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#okx-spot-and-swap).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `okx_recorder` (`crates/market_data/src/okx.rs`), run as one systemd unit per category (`monte-recorder-okx-spot` and `monte-recorder-okx-perp`). `OKX_CATEGORY` (`spot` or `perp`) on a unit refuses instruments of the other kind.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "okx-perp",
    "binary": "okx_recorder",
    "extra_env": {
      "OKX_CATEGORY": "perp"
    },
    "instruments": [
      { "inst_id": "BTC-USDT-SWAP" },
      { "inst_id": "MON-USDT-SWAP" }
    ]
  }
  ```

  For spot, use `"name": "okx-spot"`, `"OKX_CATEGORY": "spot"`, and spot `inst_id` entries (for example `{"inst_id": "MON-USDT"}`). For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **`instrument-metadata.json` (required for swaps):** every `OKX.*P` swap must have its contract multiplier registered in `crates/market_data/config/instrument-metadata.json` (spot markets need no entry):

  ```json
  "OKX.BTCUSDTP": {
    "quantity_multiplier": 0.01
  }
  ```

  Verify all entries against OKX's live instruments API:

  ```sh
  PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges okx
  ```

- **Strategy `feed_settings` (optional):** OKX books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "OKX.MONUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `OKX_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `OKX_BOOK_CHANNEL` | `books` | Default `books` arbitrates 10 ms `bbo-tbt` over 100 ms `books`; also accepts `books5`, `bbo-tbt`, `books50-l2-tbt` (VIP4+), `books-l2-tbt` (VIP5+) |
  | `OKX_WS_URL` | `wss://ws.okx.com/ws/v5/public` | Public WebSocket endpoint (default port 443) |
  | `OKX_REST_URL` | `https://www.okx.com` | `/api/v5/public/instruments` lookup |
  | `OKX_API_KEY` | *(none)* | Required for WS login when `OKX_BOOK_CHANNEL` is `books50-l2-tbt` or `books-l2-tbt` |
  | `OKX_API_SECRET` | *(none)* | Required for WS login when `OKX_BOOK_CHANNEL` is `books50-l2-tbt` or `books-l2-tbt` |
  | `OKX_API_PASSPHRASE` | *(none)* | Required for WS login when `OKX_BOOK_CHANNEL` is `books50-l2-tbt` or `books-l2-tbt` |

### Output

```text
MARKET_DATA_ROOT/okx/<category>/events/<inst_id>/YYYY/MM/DD/START_STOP.avro
```

- `<category>` is `spot` or `swap`: an `OKX_CATEGORY` of `perp` records under `swap`.
- **Schema:** [okx_market_event.avsc](../../../crates/market_data/schemas/okx_market_event.avsc).

### Venue documentation

- [OKX market data WebSocket channels](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)
