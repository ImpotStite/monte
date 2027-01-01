# Ondo Perps Market Data

Live-only depth images and aggressor trades for Ondo USD perpetuals over a public WebSocket.

| | |
| --- | --- |
| **Products & IDs** | USD perpetuals (`BTC-USD.P` → `ONDO.BTCUSDP`) |
| **Book** | `depthBooksPerps` replaces the full image of up to 100 aggregate levels per side |
| **Trades vs. book** | Trades lead. The Feed removes traded liquidity on arrival. **[RPI trades](../../checklists/new-market-data-source.md#rpi-trades): unknown.** Perpetual orders accept an `rpi` field, but [public trades carry no flag](#trades-and-book-alignment) |
| **Per-event updates** | One row per print. A depth image can reflect multiple changes. |
| **Same-event correlation** | No shared sequence between trades and depth. A trade ID identifies one print. |
| **Venue time ⇒ distinct event** | No. Separate prints can share the same execution time. |
| **Clock** | Replay defaults to `receivedTimestampNs`. Both streams support venue time from the row’s `time`. |
| **Seeding & backfill** | First depth image live, up to 15 minutes of snapshot lookback in replay. No historical backfill. |
| **Simulation & trading** | `Levels` queue (`images = true`, `book_lead_ns = 0`) · [Ondo Perps Order Entry](../order-entry/ondo.md) |
| **Units** | Base units for depth and trades |
| **Config hot-reload** | The recorder checks `MARKET_DATA_RECORDED_INSTRUMENTS` every 60 seconds by default and subscribes to added markets. |

::: warning Watch out
- **Independent sequences.** A print can precede the image that reflects it. Never compare sequence numbers across channels.
- **Live-only recording.** A new image restores depth after a disconnect. It cannot recover missed trades.
- **Market discovery.** The recorder expects every perpetual pair in `/v1/markets` to include `tradingState`. A missing field on any pair prevents startup.
:::

## How the Feed Works

### Instruments

The recorder resolves the native ID in `/v1/markets` under `perps.tradingPairs`. It uppercases the base and appends `USDP`. Each segment records the native market, base, quote, price tick and base quantity step.

### Book

Each `depthBooksPerps` update replaces both sides. A level omitted from the next image disappears. Top of book alone cannot seed a depth walk. The Engine keeps only levels within 200 bps of the midpoint by default; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

`tradesPerps` uses `numPastTrades: 0` to exclude history on subscribe. Each print carries an ID, aggressor side, size and price. The Feed cleans traded liquidity before the next image. See [queue measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#ondo-perps).

A Retail Price Improvement (RPI) order is a market maker's quote that mainly retail traders can take. Ondo's API docs mention an `rpi` field that only perpetual orders accept, but not whether depth includes these orders or how their trades appear. On 2026-12-27 neither the documented trade fields nor live trades had a flag. If an RPI trade does print at a visible price, the Feed removes visible size it never took until the next image restores it.

### Clock and latency

The recorder preserves the row's RFC3339 `time` and local receipt in nanoseconds. It also records the frame `timestamp` when supplied. Venue time uses the row time on both streams. The initial image can be older than the subscription. Measured delays include any clock skew.

::: details Public WebSocket comparison
A 2026-12-21 sample of 13,458 depth images and 99 prints across BTC, ETH, SOL, HYPE, NVDA and SPCX gave these median receive times relative to row time, rounded to milliseconds.

| Channel | Median |
| --- | ---: |
| Top of book | 89 ms |
| Depth | 111 ms |
| Trades | 89 ms |

The recorder subscribes to depth and trades. Top of book was faster but has an independent sequence and cannot safely replace the first level of an older image.
:::

## Gaps and Validity

The Feed waits for a snapshot. Each new image is self-contained. On reconnect the recorder emits an empty image to clear the book and starts a new trade sequence. A trade sequence gap within a connection stops the recorder. Public trades missed during downtime cannot be reconstructed from depth.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for supervision, shared settings and segment spooling.

### Configuration

Add this entry to `recorders` in `production-services.json`.

```json
{
  "name": "ondo",
  "binary": "ondo_recorder",
  "instruments": [
    { "market": "BTC-USD.P" }
  ]
}
```

| Variable | Default | Purpose |
| --- | --- | --- |
| `ONDO_REST_URL` | `https://api.ondoperps.xyz` | Market definitions from `/v1/markets` |
| `ONDO_WS_URL` | `wss://api.ondoperps.xyz/ws` | Public depth and trade subscriptions |

::: details Local smoke-test command
Run from the repository root. The capture uses a temporary directory and disables segment registration.

```bash
workdir=$(mktemp -d)
printf '%s\n' '{"instruments":[{"market":"BTC-USD.P"}]}' > "$workdir/instruments.json"
MARKET_DATA_ROOT="$workdir/data" \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS="$workdir/instruments.json" \
RUN_SECONDS=15 \
cargo run -p monte-market-data-recorder --bin recorder -- ondo
```
:::

### Output

```text
MARKET_DATA_ROOT/ondo/perp/events/<market>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

The directory uses the native market ID, such as `BTC-USD.P`. Production uses `SEGMENT_SECONDS=900`. The [Avro schema](../../../crates/market_data/schemas/ondo_market_event.avsc) stores depth images and trades in the same stream.

::: details Live fixture verification
The 2026-12-21 BTC recording covers 02:54:23–02:55:48 UTC. Two runs of
`feed_replay --type all` agreed byte for byte on 364 packets with 328
images and 54 prints. The prints matched the REST trade history by
venue time, aggressor side, price and size, totaling 0.7059 BTC and
32,132.5619 USD. The post-only Quoter fixture has five fills from trades
and fourteen from crossing images.
:::

### Venue documentation

- [REST market directory](https://docs.ondoperps.xyz/api-reference/rest-spec.json)
- [WebSocket channels and payloads](https://docs.ondoperps.xyz/api-reference/ws-spec.json)
- [Sequence number scopes](https://docs.ondoperps.xyz/api-reference/websocket-sequence-numbers)
