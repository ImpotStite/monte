# Public Websocket Feeds

Where the CDC (Crypto.com), Hyperliquid, Coinbase, Kraken, Polymarket and Upbit
recorders put their files, and what the file names mean. Use it to find a
recording on disk, or when you change one of these recorders.

A recorder connects to the venue's public websocket and saves each order book
update and trade. It splits them into **segments**: one file per market for each
15 minutes. [Recording](../../architecture/recording.md) explains the recorder
itself, and the [spec overview](README.md) explains how the files are replayed.

## Shared Layout

For example, Coinbase's MON-USD market from 14:15 to 14:30 UTC on 10 November
2026 is one file:

```text
coinbase/events/MON-USD/2026/11/10/1794320100000000000_1794321000000000000.avro
```

All six venues follow this pattern, under the market data root
(`MARKET_DATA_ROOT`):

```text
<venue>/events/<market>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Times** are UTC, in nanoseconds since the Unix epoch.
- **Files are [Avro](https://avro.apache.org/docs/)**, a binary format that
  stores its schema in the file.
- **Book updates and trades share one file**, in the `events` directory.

`<market>` is the venue's own name for the market, not Monte's
[instrument ID](../instruments.md):

| Venue | `<market>` | Example | Row schema | How rows are replayed |
| --- | --- | --- | --- | --- |
| CDC | `instrument_name` | `BTC_USD`, `BTCUSD-PERP` | [cdc_market_event.avsc](../../../crates/market_data/schemas/cdc_market_event.avsc) | [CDC](../../venues/market-data/cdc.md) |
| Coinbase | `product_id` | `MON-USD` | [coinbase_market_event.avsc](../../../crates/market_data/schemas/coinbase_market_event.avsc) | [Coinbase](../../venues/market-data/coinbase.md) |
| Hyperliquid | `coin` | `BTC` | [hyperliquid_market_event.avsc](../../../crates/market_data/schemas/hyperliquid_market_event.avsc) | [Hyperliquid](../../venues/market-data/hyperliquid.md) |
| Kraken | Pair, with `-` for `/` | `USDC-USD` | [kraken_market_event.avsc](../../../crates/market_data/schemas/kraken_market_event.avsc) | [Kraken](../../venues/market-data/kraken.md) |
| Polymarket | `token_id` | A long decimal number | [polymarket_market_event.avsc](../../../crates/market_data/schemas/polymarket_market_event.avsc) | [Polymarket](../../venues/market-data/polymarket.md) |
| Upbit | `market` | `KRW-BTC` | [upbit_market_event.avsc](../../../crates/market_data/schemas/upbit_market_event.avsc) | [Upbit](../../venues/market-data/upbit.md) |

### When files start and end

- **Files change over at fixed times**, every `SEGMENT_SECONDS` (default 900):
  `:00`, `:15`, `:30` and `:45`. The websocket stays open.
- **A run's first and last files can be shorter.** The first starts when
  recording starts, and the last ends when the recorder stops.
- **A file still being written has no end time:** `<segment_start_ns>.avro`. It
  gets its full name when it closes.

A gap between one file's end and the next one's start means nothing was recorded
then. See [File names and discovery](README.md#file-names-and-discovery) for how
replay picks files, including older ones named differently.
