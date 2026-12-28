# Historical Candle Replay

Use candle replay to test a target position over a long history of open, high,
low, close and volume (OHLCV). Each run reads one instrument at one interval.
It uses Monte's Rust `SignalGraph` and samples once per completed candle.

A candle cannot tell you the spread, queue position, or whether the high came
before the low. For resting orders, trading latency, or the Quoter and
Aggressor Actors, use [strategy simulation](build-a-strategy.md) with recorded
books and trades.

## Run A Candle Replay

Run from the repo with `PYTHONPATH=src MONTE_CARGO_PROFILE=release`. This
example downloads January 2024 in UTC. Keep the input file to replay the same
history offline. The sizes and costs are illustrative assumptions.

```python
from monte.candles import CandleSimulation, download_candles, replay_candles
from monte.signals import CandleField, Constant, EMA, TimeClock

instrument = "BINANCE.BTCUSDT"
path = download_candles(
    "btc-hourly.jsonl",
    instrument=instrument,
    interval="1h",
    start_ns=1_704_067_200_000_000_000,
    end_ns=1_706_745_600_000_000_000,
)

close = CandleField(instrument, "close")
average = EMA(close, TimeClock(3600), Constant(24))
replay_candles(
    path,
    "result.csv",
    outputs={"close": close, "ema": average},
    simulation=CandleSimulation(
        target_position=0.01 * (close > average),
        slippage_bps=2,
        taker_fee_bps=10,
        max_participation=0.001,
    ),
)
```

Omit `simulation` to sample only. The CSV starts with the exclusive `end_ns`
of the candle, followed by the named Signals in alphabetical order. Invalid
Signals have blank cells. Use letters, digits and underscores for column
names and avoid the simulation column names below.

## Coverage

| Venue API | Supported instrument examples | Volume in base units |
| --- | --- | --- |
| Binance [spot](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints) and [USD-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data) | `BINANCE.BTCUSDT`, `BINANCE.BTCUSDTP` | Kline volume |
| [Bybit](https://bybit-exchange.github.io/docs/v5/market/kline) | `BYBIT.BTCUSDT`, `BYBIT.BTCUSDTP` | Spot or linear volume |
| [OKX](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history) | `OKX.BTCUSDT`, `OKX.BTCUSDTP` | Spot `vol`, swap `volCcy` |
| [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#candle-snapshot) | `HYPERLIQUID.BTCUSDCP` | Main-dex perpetual volume |

The importer accepts USDT spot pairs and linear USDT perpetuals on the first
three venues, and Hyperliquid main-dex USDC perpetuals. Write the coin in upper
case: Hyperliquid's `kPEPE`, which is priced per thousand PEPE, is
`HYPERLIQUID.KPEPEUSDCP`. Hyperliquid only serves the most recent 5,000 candles.
Choose a longer interval for a longer history.

Intervals are `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `12h` and
`1d`. Both endpoints must align to the UTC interval. The importer requests
exactly `[start_ns, end_ns)` and checks that all candles have closed. It
sorts each page and rejects gaps, duplicates, unconfirmed OKX rows and
impossible prices or volume. If the venue no longer serves part of the range,
the download fails and leaves any existing file intact.

These are local research files outside the recorder archive. Each JSONL
file starts with `instrument`, `interval_ns`, `start_ns` and `end_ns`.
Each following line has `start_ns`, `open`, `high`, `low`, `close` and
`volume`. The reader checks the declared range through the last row. Keep
the file and the Python config together to reproduce a run.

## Execution And Accounting

The simulator evaluates `target_position` once per completed candle and fills
at most once per candle interval (whatever interval the file uses, from `1m`
to `1d`), with no intrabar trading. For example, on a `1h` series:

```text
hour ending 10:00    publish OHLCV, sample Signals, decide target
next hour's open     fill the prior decision at the reported open plus costs
hour ending 11:00    mark the position, report the fill, decide again
```

- The simulator starts flat. At each close, `target_position` is the desired
  signed position in base units. A valid zero asks to flatten. An invalid
  target requests no trade and leaves the existing position in place.
- The signed change is capped at `max_participation × just-closed volume`.
  This is a sizing assumption based on known volume. It gives no guarantee
  of liquidity at the next open. A zero-volume candle has no opening trade
  and fills nothing. Each close replaces the previous decision.
- `fill_quantity` is signed. Buys pay the open times `1 + slippage_bps / 10000`
  and sells receive the open times `1 - slippage_bps / 10000`. The CSV leaves
  `fill_price` blank without a fill. `slippage_quote` reports the cost already
  included in that price. `fee_quote` uses absolute fill notional at that
  price and the supplied taker fee.
- `position` and cumulative `quote_pnl` reflect the fill at this candle's open
  and the mark at this candle's close. Only the position held across the gap
  earns the change from the previous close to this open. The last target has
  no following fill. Open inventory remains marked to the last close.

The simulator uses the venue's reported open. On Bybit, this can equal the
previous close even when the first trade of the new interval is at a
different price. The first trade can also precede delivery of the completed
candle. Treat next-open fills as an assumption and test several costs.

The model does not enforce balance, borrow, tick or lot constraints and
excludes funding, liquidation and financing. A short spot target assumes borrowing.
The close is a PnL mark only. Candle replay cannot compute Monte markouts
because it lacks the book required for Microprice.
