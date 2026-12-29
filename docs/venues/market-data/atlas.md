# ATLAS Market Data

Live-only level-delta and trade feed for ATLAS perpetual and spot markets, from the public `/market/ws` websocket.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`ATLAS.BTCUSDTP`) and spot (`ATLAS.ZROUSDT`), addressed by numeric `marketId` (a perp's is `2^32 + id`) |
| **Book** | Real-time `bbo` (depth 1) arbitrated over `order_book` (one venue snapshot on subscribe up to 500 levels a side, then 50 ms-conflated absolute level changes); capped at `max_book_depth_bps` |
| **Trades vs. book** | **Sequence-gated cleaning** (`trades_lead_the_book: false`, `trades_lead_the_book_by_sequence: true`) — trades lead 50 ms `order_book` ~88–90% of the time and trail ~10–12% (and trail real-time `bbo` by ~5 ms); the Engine applies a trade only when its `core:<seq>:<idx>` sequence exceeds the book's `updateId` and its venue timestamp exceeds the book's latest venue timestamp. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): unknown. Trades carry no flag for them |
| **Per-event updates** | **Mixed (`bbo` event-driven; `order_book` 50 ms-conflated; `trades` per-fill)** — although `order_book` subscribes with `interval: "0ms"`, ATLAS currently serves the exact same 50 ms per-market wall-clock conflated frames as `"50ms"` and omitted `interval` (100% of `dt_vts` are exact multiples of 50 ms). `bbo` is genuinely event-driven (median `dt_vts` 3 ms, min 0 ms, up to ~48 ms ahead of `order_book`), and `trades` emits one print per fill. |
| **Same-event correlation** | **Yes (via `core:<seq>:<idx>` and `updateId`)** — `tradeId` carries `core:<core_seq>:<fill_idx>`: multi-level fills from one taker order share `<core_seq>` with incrementing `<fill_idx>`, and `<core_seq>` lies in the same monotonic sequence space as `order_book`'s `updateId` (`prev_update_id < core_seq <= next_update_id`). The recorder parses `<core_seq>` into `sourceSequence` on trade rows (and replay falls back to parsing `tradeId` for older archives). `bbo` carries no `updateId` (`sourceSequence: null`), only millisecond `T`. |
| **Venue time ⇒ distinct event** | **Unmeasured (assume No)** — `order_book`, `bbo`, and `trades` share the venue's millisecond wall clock, and multiple real-time `bbo` or sweep fills can share the same millisecond. |
| **Clock** | Replay on receive time; the venue's message `timestamp` / `T` (ms) preserved (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | No minute book snapshots; late joiners seed from level updates; **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#atlas) (spot and perps, 15 ms book lead) · [ATLAS Order Entry](../order-entry/atlas.md) *(perps only)* |
| **Units** | Base units (markets whose size multiplier is not 1 are refused; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-atlas` after editing `instruments` |

::: warning Watch out
- **No minute book snapshots:** ATLAS sends a snapshot only on subscribe, so a consumer that joins later seeds from level updates and never holds a book it can prove complete.
- **`order_book` `interval: "0ms"` is currently 50 ms-conflated:** `atlas.subscribe` accepts only `"0ms"`, `"50ms"`, or omitted, and all three emit byte-for-byte identical 50 ms-conflated frames. The recorder therefore arbitrates the real-time `bbo` stream over `order_book` to avoid up to ~48 ms of stale top-of-book latency.
- **Live-only:** a stopped recorder leaves a permanent gap.
:::

## How the Feed Works

### Instruments

- **Native ID:** the `marketId` from `atlas.getSymbols` (`4294967297` is the BTC perp; a spot market's is its `id`).
- **Instrument ID:** a perp is its base, its quote and `P` (`BTCUSDT-PERP` is `ATLAS.BTCUSDTP`); a spot market is its base then its quote (`ZRO/USDT` is `ATLAS.ZROUSDT`). The rule is in `crates/venues/src/atlas.rs`, with a test pinning every mainnet market's name.
- **Validation & units:** at startup the recorder looks each market up with `atlas.getSymbols` and refuses an unlisted `marketId` or a market whose size multiplier is not 1.
- **Market definitions:** each segment header carries the instrument, `marketId`, kind, the venue's symbol, base, quote, tick size, lot size, minimum and maximum order size and notional, and the aggressive collar (the maximum price band beyond the reference price that aggressive orders may cross, preventing extreme sweeps) under `market_definition`. Simulation reads the lot size, minimum order size and minimum notional from it. See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Real-time `bbo` arbitrated over 50 ms `order_book`:** measured live on 2026-12-14 across all 26 markets (10,976 deltas), `order_book` with `interval: "0ms"` returns byte-for-byte identical frames to `"50ms"` and omitted `interval` — every market flushes on a fixed per-market 50 ms wall-clock phase (`100%` of `dt_vts` are exact multiples of 50 ms). Meanwhile `bbo` is genuinely event-driven (248 frames vs. 61 on `order_book` over 15 s on `BTCUSDT-PERP`, median `dt_vts` 3 ms, min 0 ms). The recorder subscribes to both (`order_book` keeps `interval: "0ms"` in case ATLAS enables unbatched deltas later) and merges them in `MergedBook` ordered by venue millisecond timestamp (with a sub-ms tie-breaker so multiple same-ms `bbo` updates are all applied, and `order_book` winning same-ms ties to reconcile full depth every 50 ms).
- **Message order:** each `order_book` message carries `updateId` (increasing, not contiguous), and each change names the message before it (`prevUpdateId`). There is no checksum. `bbo` carries no `updateId`, only `T` (ms) and per-subscription frame `seq`.
- **Seeding:** like Lighter's, the feed does not wait for a snapshot (`feed_waits_for_a_snapshot` is false), since one comes only on subscribe; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).

### Trades and book alignment

- **Trades:** `trades` sends the last 50 trades on subscribe, then each new trade with its aggressor side and `tradeId` (`core:<core_seq>:<fill_idx>`). The trades sent on subscribe are history and are not recorded. The recorder parses `<core_seq>` into `sourceSequence` (and replay falls back to parsing `tradeId` for older archives).
- **Trades leading the book:** measured live on 2026-12-14, `trades` publishes per fill with ~5–6 ms higher publish latency than `order_book` and `bbo` (`recv_wall - vts` median ~86.8 ms for `trades` vs. ~81.5 ms for `order_book` and ~81.6 ms for `bbo`). Against 50 ms `order_book` alone, trades lead ~88–90% of the time (by up to ~44 ms) and trail ~10–12% (fills landing within ~5–6 ms before a 50 ms flush tick); against real-time `bbo`, `bbo` normally arrives ~5 ms before `trades`. Blind `trades_lead_the_book` stays `false`, and `trades_lead_the_book_by_sequence` is `true`: the Engine applies a trade locally only when its `core_seq > book.updateId` and its venue timestamp exceeds the book's latest venue timestamp (so pre-`bbo` archives and `bbo`-gap windows get immediate trade cleaning without double-subtracting book-first or `bbo`-first fills). See [Handling Leading Trades](../../analysis/leading-trades.md#atlas) and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** the recorder's receive time (`receivedTimestampNs`). `timestampNs` is the message's `timestamp` (ms) for `order_book`, `T` (ms) for `bbo`, and the trade's `timestamp` (ms) for `trades`.
- Simulation supports venue time (`ConstantVenue`). Clock alignment between trades and book updates remains unverified.
- **Transport choice:** the venue offers one market websocket (`/market/ws`); arbitrating `bbo` over `order_book` cuts top-of-book latency by up to ~48 ms.

## Gaps and Validity

- **Sequence checks:** each subscription (`order_book`, `bbo`, `trades`) numbers its frames (`seq`, from 1). A frame that skips, repeats or steps back, or an `order_book` change whose `prevUpdateId` is past the book's `updateId`, means frames were lost: the recorder drops that subscription's frames, invalidates that depth in `MergedBook` (keeping the other book depth live if synced, or emitting an empty `Snapshot` unseed marker if neither depth remains synced), unsubscribes and subscribes again, and the new snapshot replaces that depth. An `order_book` change at or before the book's `updateId` is stale and skipped.
- **Disconnects:** the recorder exits with an error when the socket ends, goes silent for 60 s, or the venue closes a subscription (`stream.closed`), so the service manager restarts it.
- **Feed validity:** see [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 15 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

On spot and perpetuals, the best bid and offer (BBO) can change before the
trade arrives. The 50 ms depth feed can combine several changes. Within the
15 ms window, the simulator [matches delayed trades](../../concepts/simulator-fill-model/level-venues.md#which-reduction-can-a-delayed-trade-explain)
by exchange sequence number. If the bid at a price changed at sequences 100
and 110, a sell at that price with sequence 107 can explain the second
change. Sequences 100 and 111 fall outside that interval. A trade without
a sequence number uses receipt order.

## Recording and Development

```json
{
  "name": "atlas",
  "binary": "atlas_recorder",
  "instruments": [{"market_id": 4294967297}]
}
```

- **Binary:** `atlas_recorder` (`crates/market_data/src/atlas.rs`).
- **Env vars:** `MARKET_DATA_RECORDED_INSTRUMENTS` and `MARKET_DATA_SEGMENT_SPOOL` (required); optional `ATLAS_API_URL` (default `https://api.atlas.layerzero.network`) and `ATLAS_WS_URL` (default `wss://ws.atlas.layerzero.network`).
- **Output layout:** `atlas/<perp|spot>/events/<SYMBOL>/YYYY/MM/DD/`, schema `crates/market_data/schemas/atlas_market_event.avsc`.
- **Replay:** the shared level archive (`crates/market_data/src/replay/atlas.rs`).
- **Fixture:** `tests/fixtures/market_data/atlas/` holds about five minutes of the BTC perp, sampled by `tests/test_level_book_signal_sampling.py`.
