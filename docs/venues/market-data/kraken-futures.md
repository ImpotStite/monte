# Kraken Futures

Kraken Futures streams USD linear perpetual books and aggressor trades over the [Unified WebSocket](https://docs.kraken.com/exchange/api-reference/unified-websocket).

## At a Glance

| Property | Value |
| --- | --- |
| Instrument | `KRAKEN.BTCUSDP` for `PF_XBTUSD` |
| Book | Absolute price levels, 1,000 per side by default |
| Trades | Base quantity, aggressor side, numeric trade ID. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| Recovery | CRC32, resubscribe and minute images |
| **Simulation & trading** | `Levels` queue model (53 ms book lead) · [Kraken Futures order entry](../order-entry/kraken-futures.md) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s. Restart to remove markets |

::: warning Watch out
Use native product IDs in the recorder. The instrument uses the base from the instruments API, so `XBT` becomes `BTC`. Inverse, dated and negative-precision products are unsupported.
:::

## How the Feed Works

### Instruments

The recorder resolves each pair against [instruments](https://futures.kraken.com/derivatives/api/v3/instruments). It requires an active `PF_` flexible future with USD quote and contract size one. Price increments come from `tickSize`. A quantity step is 10 raised to the negative of `contractValueTradePrecision`. Each segment includes these rules and the product’s `makerProtectionMillis` when Kraken supplies it. Run one recorder unit per archive root and list all products in that unit.

### Book

The [book](https://docs.kraken.com/exchange/api-reference/unified-ws/book) subscription requests a snapshot. Deltas replace quantities, zero deletes a level and levels outside the selected depth are dropped. The recorder hashes the original decimal digits for the top ten asks and bids. The recorder verifies each update before publishing it. All frames for a product from one socket read share one live envelope, matching replay packet boundaries. It archives a verified image every minute.

The Engine keeps only levels within 200 bps of the midpoint by default; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

A trade can arrive before the first verified snapshot. The recorder includes an empty book before that first trade so both live and replay consumers discard any prior book. A failed checksum also clears the book at the time the recorder detects the failure. Only a verified, nonempty image restores it. Each product must receive a verified snapshot and either a trade subscription acknowledgment or a trade within 15 seconds. Heartbeats cannot satisfy either requirement.

### Trades and book alignment

The [trade](https://docs.kraken.com/exchange/api-reference/unified-ws/trade) subscription skips historical prints. [Measured ordering](../../analysis/leading-trades.md#kraken-futures) varies, so the Feed relies on book updates for displayed quantities and does not subtract trades from its book. The [simulator](../../concepts/simulator-fill-model/level-venue-measurements.md#kraken-futures) uses venue timestamps to match delayed trades to reductions at the same price and resting side.

### Clock and latency

Both channels carry RFC 3339 timestamps with fractional seconds. The recorder preserves nanoseconds and uses socket receive time for replay. Each trade retains its numeric ID in `source_sequence`. Each live update carries its own venue timestamp, so trades with different execution times in a single read stay distinct for signals such as `AggressorTradeImpulse`. Minute images use recorder time. Delivery delay varied on both channels during the capture.

::: details Transport comparison on 2026-12-20
A 150 s simultaneous capture from one VM matched 503 PF_XBTUSD prints one to one by side, price, size and venue time within 5 ms. The table uses local millisecond receive times. The VM was compiling during the capture, so these tails include scheduling delays.

| Measurement | p50 | p99 |
| --- | ---: | ---: |
| Unified book receive minus venue | 67 ms | 479 ms |
| Unified trade receive minus venue | 69 ms | 449 ms |
| Derivatives v1 trade receive minus Unified | −1 ms | 31 ms |

The legacy socket had a small median advantage. Unified provides submillisecond timestamps, book checksums and the supported migration path ahead of the [v1 shutdown](https://docs.kraken.com/exchange/api-reference/unified-websocket).
:::

## Gaps and Validity

A checksum failure invalidates the book with an empty snapshot until a fresh snapshot verifies. Three consecutive mismatches, a rejected subscription, a closed connection or 15 seconds of silence end the recorder. Restart gaps remain visible in segment names. There is no backfill.

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 53 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained reductions as
cancels and estimates how much was ahead. A matching print within the lead replaces
that estimate to avoid counting the reduction twice.

The simulator pairs delayed prints with reductions by resting side, price and venue
timestamp. Only orders already resting at the reduction can fill from the matched
quantity, even if a new order arrives before the print.

## Recording and Development

Add this entry to `recorders` in `production-services.json`.

```json
{
  "name": "kraken-futures",
  "binary": "kraken_futures_recorder",
  "instruments": [{"pair": "PF_XBTUSD"}, {"pair": "PF_MONUSD"}]
}
```

For a local run, set `MARKET_DATA_RECORDED_INSTRUMENTS` to a file containing the instruments object, `MARKET_DATA_SEGMENT_SPOOL` to a directory or `none`, and `MARKET_DATA_ROOT` to the archive root. Use `RUN_SECONDS` for a bounded capture. Set `MARKET_DATA_NATS_URL` for live publishing. Segments land under `kraken/events/PF_XBTUSD/YYYY/MM/DD/`.

::: details Wire settings
| Variable | Default |
| --- | --- |
| KRAKEN_FUTURES_WS_URL | wss://uws.kraken.com/v2/public |
| KRAKEN_FUTURES_REST_URL | https://futures.kraken.com/derivatives/api/v3 |
| KRAKEN_FUTURES_BOOK_DEPTH | 1000 (also 10, 25, 100 or 500) |
:::
