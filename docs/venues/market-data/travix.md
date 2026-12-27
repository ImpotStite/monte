# Travix Market Data

Live-only level-book and trade feed for Travix perpetual markets over public WebSocket channels.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`TRAVIX.BTCUSDCP`, `TRAVIX.MONUSDCP`) |
| **Book** | Venue snapshot on subscribe + strictly sequenced level deltas (`v1_orderbook/<pair_id>`) with `book_epoch` and FNV-1a 64-bit checksum, plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **No local cleaning** (`trades_lead_the_book = false`, unmeasured pending live production volume). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): unknown. Trades carry no flag for them |
| **Per-event updates** | **Strictly sequenced book deltas (`sequence == prev + 1`) and per-trade prints** (whether each book `sequence` is 1:1 with a matching-engine event or batched is unmeasured pending live volume). |
| **Same-event correlation** | **No** — book rows archive `sourceSequence` (`sequence`), `bookEpoch`, and `checksum`, while trade rows set those to `None` and carry `tradeId`; no shared ID links trades to each other or to book deltas. |
| **Venue time ⇒ distinct event** | **No** — book frames carry no venue timestamp (`timestampNs = receivedTimestampNs`), while trades carry ms `timestamp`. |
| **Clock** | Replay on `receivedTimestampNs`; book frames have no venue timestamp (`timestampNs = receivedTimestampNs`); trades preserve ms `timestamp`; `supports_venue_time`: **yes** (trades only) |
| **Seeding & backfill** | Seeds from venue snapshots or 1-minute book images (`feed_waits_for_a_snapshot = true`); **live-only** (no backfill) |
| **Simulation & trading** | [Level queue](../../concepts/simulator-fill-model/level-venue-measurements.md#travix) (provisional, 0 ms book lead, explicit `fees_bps` required) · [Travix Order Entry](../order-entry/travix.md) |
| **Units** | Base units (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **Book frames carry no venue timestamp:** `v1_orderbook` messages have no exchange timestamp, so archived book rows set `timestampNs = receivedTimestampNs` (trades carry ms `timestamp`).
- Use receive time for sparse trades. With `ConstantVenue`, untimed book changes between trades inherit the previous trade time, which can move them substantially earlier.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** contract pair symbol (`{"symbol": "BTC-USDC"}`, `"ETH-USDC"`, `"MON-USDC"`), resolved via `GET /api/v1/contract/pairs` and `GET /api/v1/contract/pairs/{id}` on the configured REST endpoint (default `https://beta.perp.travix.finance`).
- **Instrument ID:** `<BASE><QUOTE>P` (`BTC-USDC` → `TRAVIX.BTCUSDCP`, `MON-USDC` → `TRAVIX.MONUSDCP`), defined in `crates/venues/src/travix.rs`.
- **Market definitions:** each segment header embeds `instrument`, `venue_symbol`, `pair_id`, `base`, `quote`, `price_tick`, `quantity_step`, `min_quantity`, `max_quantity`, `min_notional`, `max_leverage`, and `default_leverage` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue snapshot + level deltas:** `v1_orderbook/<pair_id>` sends an initial snapshot (`event: "snapshot"`, levels as `[price, quantity]` tuples), followed by incremental deltas (`event: "orderbook"`, levels as `{"price", "quantity"}` objects where `"0"` removes the level).
- **Strict validation:** every delta must advance `sequence` by exactly `1` within the same `book_epoch`. After each snapshot or delta, the recorder verifies the book is not crossed and recomputes Travix's FNV-1a 64-bit checksum over the top `checksum_depth` (default 20) bids and asks (`bids|<p>:<q>;...|asks|<p>:<q>;...`, with leading/trailing zeros stripped from each decimal).
- **Minute book images:** while the local book is valid, the recorder archives a full book snapshot image every minute so replay and late-joining live consumers seed from a complete book.
- **Engine depth cap:** `caps_book_depth` is `true`, trimming levels beyond `max_book_depth_bps` (200 bps default).

### Trades and book alignment

- **Public trades (`v1_trades/<pair_id>`):** carry `price`, `quantity`, `taker_is_long` (`Buy` when `true`, `Sell` otherwise), millisecond `timestamp`, and `trade_id`.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Book rows have no venue timestamp (`timestampNs = receivedTimestampNs`); trade rows store the venue's millisecond `timestamp` converted to nanoseconds in `timestampNs` (falling back to `receivedTimestampNs` if absent). See [Timestamps](../../concepts/timestamps.md).

## Gaps and Validity

- **Gap, epoch, checksum, or crossed-book recovery:** on any sequence gap, `book_epoch` change, FNV-1a64 checksum mismatch, or crossed book, the recorder logs a warning, emits an **empty-snapshot unseed marker** to both Avro and NATS, drops subsequent deltas until a fresh snapshot arrives, and unsubscribes/resubscribes `v1_orderbook/<pair_id>`. Three consecutive resyncs on one market without a contiguous update exit the recorder so systemd restarts it.
- **Seeding:** `feed_waits_for_a_snapshot` is `true`; consumers wait for a venue snapshot or minute book image before marking the feed valid.
- **Heartbeats & disconnects:** sends `{"type":"ping"}` every 25 s and exits on WebSocket error, close, or silence beyond the default limit. Travix is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

The lead is provisional because the fixtures contain no trades. Only trades carry
venue timestamps, so an archive without prints stays on receive time. Set `fees_bps`
explicitly.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary & code:** `travix_recorder` (`crates/market_data_recorder/src/bin/travix_recorder.rs`), recorder in `crates/market_data/src/travix/mod.rs` (`wire.rs`), market definitions in `crates/venues/src/travix.rs`, replay in `crates/market_data/src/replay/travix.rs`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "travix",
    "binary": "travix_recorder",
    "instruments": [
      { "symbol": "BTC-USDC" },
      { "symbol": "MON-USDC" }
    ]
  }
  ```

  For manual runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Travix books are depth-capped (`200` bps default). Override per instrument in your Strategy JSON if needed (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "TRAVIX.BTCUSDCP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `TRAVIX_REST_URL` | `https://beta.perp.travix.finance` | REST base URL for contract pair discovery (alias `TRAVIX_API_URL`) |
  | `TRAVIX_WS_URL` | `wss://beta.perp.travix.finance/ws` | Public WebSocket URL (alias `TRAVIX_PUBLIC_WS_URL`) |

::: details Local smoke-test command
Against staging where orderbooks are active:

```bash
printf '{"instruments":[{"symbol":"BTC-USDC"}]}\n' > /tmp/travix-recorded.json
MARKET_DATA_ROOT=/tmp/travix-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/travix-recorded.json \
TRAVIX_REST_URL=https://perp.travix.so \
TRAVIX_WS_URL=wss://perp.travix.so/ws \
RUN_SECONDS=15 \
cargo run -p monte-market-data-recorder --bin travix_recorder
```
:::

### Output

```text
MARKET_DATA_ROOT/travix/events/<market_dir>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Schema:** [travix_market_event.avsc](../../../crates/market_data/schemas/travix_market_event.avsc).

### Venue documentation

- [Travix](https://www.travix.finance/)
