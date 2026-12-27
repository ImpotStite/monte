# HelloTrade Market Data

Live-only full-snapshot level book and trade feed for HelloTrade perpetuals on Monad (chain 143).

| | |
| --- | --- |
| **Products & IDs** | Perpetuals only (`HELLOTRADE.BTCUSDCP`) |
| **Book** | Full venue snapshots every message (subscribed 20 levels/side, 100 ms interval; ~10 levels seen on BTC) with order counts; not depth-capped |
| **Trades vs. book** | **Trades lead** (~50 ms median) — the Engine applies each trade to the book on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** for book (`orderbook` sends 20-level snapshots on a 100 ms default interval); **Yes** for trades (`trades` emits one message per trade, plus negative-qty `TradeCorrection`s). |
| **Same-event correlation** | **No** — neither book nor trade rows carry a venue sequence, trade ID, or order/match ID. |
| **Venue time ⇒ distinct event** | **No** — `timestampNs` is local receive time (not venue time), and archived `sourceTimestampNs` reflects the 100 ms periodic book snapshot (~50 ms median behind trades), so a trade and the snapshot reflecting it have different timestamps. |
| **Clock** | Replay on receive time (stored in `timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Every book message replays as a `BookSnapshot` (complete from first book packet, plus segment checkpoints); **live-only** (no backfill) |
| **Funding** | [Backfill settled funding](../../operations/data-backfill/README.md#perpetual-funding) separately from the book and trades. Simulation uses the rate and mark price from each settlement. |
| **Simulation & trading** | `Levels` queue model (book images, trades first, 0 book lead; no order modify) · [HelloTrade Order Entry](../order-entry/hellotrade.md) |
| **Units** | Underlying base units (symbols with a contract size are refused; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-hellotrade` after changing instruments |

::: warning Watch out
- **No aggressor side or trade ID:** direction is inferred from the BBO and tick rule (`infer_side`); trades with no inferable direction are archived but never reach signals.
- **Negative quantities are trade cancellations, not sell prints:** they are archived as typed correction records and skipped in replay (the Engine never retracts earlier trades or subtracts their volume).
- **Tiny `1e-8` BTC prints:** arrive roughly twice a minute; the simulator's trade-through cap prevents a dust print trading past your resting price from unrealistically filling your entire resting order.
- **Live-only & manual crash finalization:** a stopped recorder leaves a permanent gap, and HelloTrade's custom archive writer does not yet finalize a crashed run's open file on restart (run the [finalizer](../../operations/recorder-setup/repair.md)).
:::

## How the Feed Works

### Instruments

- **Native ID:** HelloTrade's symbol (`BTC`, `NVDA`), the same `native_id` order entry trades.
- **Instrument ID:** `<SYMBOL><QUOTE>P` (`BTC` -> `HELLOTRADE.BTCUSDCP`), from the naming rule in `crates/venues/src/hellotrade/market.rs`. HelloTrade lists only perpetuals.
- **Validation & units:** at startup, the recorder reads the `instruments` channel's listing on a connection of its own and refuses any symbol the venue does not list or any symbol carrying a contract size. Quantities are therefore always in the underlying, and no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries, under `market_definition`, the instrument, symbol, numeric ID (the one orders sign as `market`), kind (always `perp`), base, quote (`USDC`), and price and quantity precisions. Newer segments also carry the listing's order limits (`min_quantity`, `max_quantity`, `quantity_increment`, and `max_order_value`), which simulation uses to size orders. Older segments name their market through their market directory's sidecar (`legacy-market.json`). See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Full venue snapshots:** every book message is a full snapshot of the top levels a side at the subscribed depth and interval (default 20 levels, 100 ms), recorded from HelloTrade's unauthenticated public websocket. In practice, about 10 levels a side and ~0.2 book messages/s are seen on BTC (2026-10-24), since HelloTrade trades rarely; see [Venue Book Messages](../../architecture/venue-book-messages.md).
- **Order counts, no order-by-order depth:** levels carry order counts, with no order-by-order data. Because HelloTrade permits 8-decimal prices, almost every level holds just one order at an arbitrary sub-cent price — so an order of ours quoted on a coarser tick rarely collides with an existing resting order and sits alone at the front of its own level. This feed suits snapshot-based research, not exact order-level queue reconstruction.
- **No seeding step:** every book message replays as a `BookSnapshot`, so a feed is complete from the first book packet; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds). A book checkpoint also seeds each new segment (checkpoint rows are marked).
- **No depth cap:** unlike most level venues, the Engine does not cut HelloTrade's book to `max_book_depth_bps` from the midpoint, though it still waits for a book image and applies leading trades; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **One trade per message:** identical prints are kept, not deduplicated by price and time.
- **Inferred direction:** trades carry no aggressor side and no trade ID. Direction is inferred from the BBO and tick rule (`infer_side`: a trade at the touch — the best bid or best ask — takes its side from that touch, falling back to the tick rule comparing the print price against the prior trade) and stored in the archive. A trade with no inferable direction is archived but omitted from signals.
- **Tiny prints:** `1e-8` BTC prints arrive about twice a minute; the simulator's trade-through cap prevents one of these dust prints trading past our resting price from unrealistically filling our entire order.
- **Trade cancellations (negative quantities):** negative trade quantities are cancellations, never sell prints. They are archived as typed correction records and reported as live status events. Replay skips corrections and reports their count per instrument and requested interval — it does not retract canceled trades or subtract their volume, because the Engine cannot undo earlier trades. Corrections never generate trade signals or modify the snapshot book.
- **Non-positive filtering:** any trade without a positive price and size is dropped by the normalizer, as on every level venue; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trades lead the book:** over 2026-10-20 to 2026-10-22, 8,233 BTC trades arrived 50 ms (median) before the book image that showed them, and 89 after. Smaller samples at the touch (about a minute each) put the lead at 43 to 48 ms median, with every trade taken off its level by the next image; see [Handling Leading Trades](../../analysis/leading-trades.md#hellotrade).
- **Engine adjustment:** because `trades_lead_the_book` is `true`, the Engine applies each trade to the book as it arrives; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** runs on receive time (stored under `timestampNs`), preserving cross-channel causality; see [Timestamps](../../concepts/timestamps.md).
- **Venue time (`supports_venue_time: false`):** replay carries no venue time, so the simulator matches on receive time only.

## Gaps and Validity

- **Live-only:** a stopped recorder leaves a gap; only an independent recording can fill it. There is no historical order-book backfill adapter.
- **Disconnects & staleness:** the recorder exits with an error on a websocket close, 45 s with no message, or 60 s with no archived data (a socket can pong while the market-data subscription is stuck), so systemd restarts it. SIGINT flushes and finalizes files.
- **Recovery & reconnect dedup:** a restart resubscribes, bringing a new full image on the next book message so the book recovers at once. Reconnects skip the initial recent-trade snapshot until each symbol's zero-quantity boundary arrives, avoiding duplicate prints.
- **Feed validity:** a feed goes stale after 30 s without data. Instrument and snapshot-boundary messages are published as envelopes with no updates so the publisher sequence has no holes; see [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator matches on receive time only. The feed records no [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

The model reads book images. A print through a resting price can fill at most its
traded size, even for a `1e-8` BTC print. Repricing loses priority because
HelloTrade has no modify. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#hellotrade).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `hellotrade_recorder` in `market_data_recorder`, run as `monte-recorder-hellotrade.service`. Code: `crates/market_data/src/hellotrade/` (`mod.rs` for the connection, `event.rs`, `avro.rs`, `metadata.rs`); naming and market definition in `crates/venues/src/hellotrade/market.rs`.
- **Subscriptions:** `instruments`, `orderbook` (with configured levels and interval), and `trades`. No API key required.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "hellotrade",
    "binary": "hellotrade_recorder",
    "instruments": [
      { "native_id": "BTC" },
      { "native_id": "NVDA" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS` (listing HelloTrade symbols — the `native_id` order entry trades — and nothing else). HelloTrade does not hot-reload; restart `monte-recorder-hellotrade` after changing instruments.

- **Required runtime env vars:** `MARKET_DATA_RECORDED_INSTRUMENTS`, `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, and `SEGMENT_SECONDS=900`. Optional: `RUN_SECONDS` bounds a diagnostic run (without it a run ends after 24 hours); `AVRO_CODEC` and `AVRO_ZSTD_LEVEL` work as for the other recorders.
- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `HELLOTRADE_WS_URL` | `wss://marketdata.app.hello.trade/ws` | Public WebSocket endpoint |
  | `HELLOTRADE_LEVELS` | `20` | Subscribed depth; valid values: `1`, `5`, `10`, `20`, `100` |
  | `HELLOTRADE_ORDERBOOK_INTERVAL_MS` | `100` | Snapshot interval in ms; valid values: `100`, `1000`, `2000` |

### Output

```text
MARKET_DATA_ROOT/hellotrade/events/<raw_symbol>/YYYY/MM/DD/START_STOP.avro
```

- **Schema:** [hellotrade_market_event.avsc](../../../crates/market_data/schemas/hellotrade_market_event.avsc) (one event stream per instrument: book images, live trades, snapshot boundaries, trade corrections, and instrument metadata).
- **Row layout:** each record has typed receive and source timestamps, session ID, sequence, symbol, and checkpoint flag. A typed Avro union holds book levels (with order counts), trades with inferred side and snapshot flag, snapshot-end markers, trade corrections, or instrument metadata. No JSON event body is stored or parsed in replay.
- **Custom archive writer:** HelloTrade differs from the [recording contract](../../operations/recorder-setup/README.md#recording-contract) — it does not yet finalize a crashed run's open file on start (run the [finalizer](../../operations/recorder-setup/repair.md)), and starts its first file at its first event.
- **Spool & backfill:** the finalized-file spool registers canonical symbols in Postgres for upload and dashboard coverage. No backfill; HelloTrade is live-only.

::: details Deterministic fixture generation
- Set `HELLOTRADE_INPUT_JSONL` to a recording with `received_ns` and `message` per line.
- Offline mode disables the live stream and resolves the recorded symbols from the instrument listing the recording opens with.
- Use an isolated data root and no segment spool when generating test archives.
:::

### Venue documentation

- [HelloTrade Partial Order Book](https://docs.hello.trade/developer-tools/websocket-api/market-data/partial-order-book)
- [HelloTrade Live Trades](https://docs.hello.trade/developer-tools/websocket-api/market-data/live-trades)
