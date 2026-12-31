# Run Feed Replay

- **`feed_replay` prints one instrument's book, update by update, from
  segments.** It replays the same packet stream as signal sampling and
  strategy simulation through `MarketDataEngine`, so it shows the book a
  Signal saw.
- **Use it to tell a feed problem from a Signal problem.** If the feed looks
  right but a sampled value does not, the cause is more likely callback
  timing, validity, sampling, or a lookahead; inspect it in
  [Signal Viewer](signal-viewer.md).
- **`--type` filters what is printed, never what is applied,** so the book
  stays correct.
- **Times are UTC:** `--start-time` inclusive, `--stop-time` exclusive, both
  on `--date`.
- **The book prints after each update is applied;** level `0` is the
  innermost level on both sides.
- **A window with no updates for the instrument exits with an error;** one
  with data but no filter match exits successfully.

Other tools: [Choosing A Tool](#choosing-a-tool).

## Contents

- [What It Answers](#what-it-answers)
- [Quick Start](#quick-start)
- [Event Filters](#event-filters)
- [Reading Output](#reading-output)
- [Measure Feed Delay](#measure-feed-delay)
- [Data And Config](#data-and-config)
- [Choosing A Tool](#choosing-a-tool)
- [Troubleshooting](#troubleshooting)

## What It Answers

- Did the segment contain this packet, update, trade, or order id?
- Did a book update move the best bid or ask the way the signal saw it?
- Did a venue parser produce a locked (`best bid == best ask`), crossed
  (`best bid > best ask`), or stale-looking book?
- Is a surprising signal sampling or simulation value already visible in the
  raw feed state?

## Quick Start

From the repo root:

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:46:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

- Times are UTC. `--start-time` is inclusive, `--stop-time` exclusive, and
  both must be on `--date`.
- Without `--type`, every update in the window is printed:

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-06-03 \
  --start-time 12:00:00 \
  --stop-time 12:00:10
```

## Event Filters

`--type` controls which updates are printed, not which are applied: every
update is still replayed so the book stays correct.

| Value | Prints |
| --- | --- |
| `trade`, `trades` | Trade updates |
| `bbo`, `bbo_quantity` | Updates that change BBO (best bid and offer) price or aggregate quantity |
| `bbo_price` | Updates that change best bid or ask price |
| `all` | Every update in the range |

- Repeat `--type` or comma-separate values; they combine with OR.
- `bbo_price` suits spread or midpoint questions; `bbo` suits signals that
  depend on best-level quantity, queue depth, or top-of-book notional
  (`price × quantity` in quote currency; see
  [Trading & Market-Making Primer](../trading-primer.md) for book terms).

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:50:00 \
  --type trade,bbo_price \
  --market-data-root tests/fixtures/market_data
```

## Reading Output

The first line shows the instrument and replay window. Packets then look like:

```text
----------------------------------------- packet 0 ------------------------------------------
  timestamp:               1782068416994000000 [2026-06-21T19:00:16.994000000Z]
  updates:                 15

update 0
  update_type:             LevelUpdate
  instrument:              KURU2.MONUSDC
  timestamp:               1782068416994000000 [2026-06-21T19:00:16.994000000Z]
  venue_timestamp:         -
  source_event_type:       ...
  side:                    Buy
  price:                   0.123456
  qty_before:              1.000000
  qty_after:               2.000000
  level:                   -
book instrument=KURU2.MONUSDC top_10:
  asks:
     1 price=0.124000 total=       10.000000
     0 price=0.123900 total=        4.000000
  bids:
     0 price=0.123456 total=        2.000000
     1 price=0.123400 total=        9.000000
```

- `packet N`: display-local number, counting only packets with a printed
  update.
- `updates`: all updates in the packet, not just those matching the filter.
- `update N`: display-local index among printed updates in the packet.
- `timestamp`: replay/receive timestamp in nanoseconds and ISO-8601 UTC.
- `venue_timestamp`: venue matching-engine/event timestamp when populated (`-`
  otherwise, e.g. on chain).
- `MultiLevelUpdate` prints `level_update_count` followed by up to 20
  `level_updates` entries (`side`, `price`, `qty_before`, `qty_after`, and
  `level` when present), with `... (N more)` if truncated.
- The book is printed after the update is applied.
- Level `0` is the innermost level on both sides. Asks print from farther
  levels toward the best ask; bids from the best bid outward.
- Aggregate (L2) venues usually show price and total size per level only.
  Order-by-order (L3) venues can also show individual resting orders as
  `orders=[order_id:quantity, ...]`.
- Venue-specific fields:
  - Kuru order updates, and Kuru, KURU2, and Crystal trades, print
    fields such as owner, maker, or account id, and
    raw prices and sizes.
  - KURU2 trades also print `trade_id` and `maker_fee_quote`.
  - Level updates with on-chain attributes print `block_number`,
    `transaction_index`, `log_index`, and `transaction_hash`.

## Measure Feed Delay

`--delays` prints, for each hour, how long messages took to reach the recorder
after the venue stamped them:

```sh
cargo run -q --release -p monte-market-data --bin feed_replay -- \
  --instrument LIGHTER.DOGEUSDCP \
  --date 2026-12-11 \
  --start-time 01:00 \
  --stop-time 02:00 \
  --delays --latency-csv latency.csv
```

```text
hour (UTC)        type     messages    min ms    median       p95       p99       max
2026-12-11 01:00  book        16580      0.34      1.00      1.63      3.28     40.61
2026-12-11 01:00  trade         124      3.64     36.19    114.68    146.77    222.71
```

`--latency-csv` also writes one sample per second, the book message with the
median delay, for [`RecordedVenue`](../concepts/execution-and-simulator-semantics.md#recorded-latency),
to backtest with delays that vary as yours do. Before relying on it:

- **It measures data coming in, not orders going out.** The file gives requests
  the same delay as responses, and leaves out the venue's processing time. Use
  your own order timestamps when you have them.
- **Record where you will trade.** A recording from Tokyo gives the delay to
  Tokyo.
- **Check the clock.** An error in the recorder's clock adds to every delay. If
  messages seem to arrive before the venue stamped them, the command warns, and
  it writes no file if that happens for most messages in a second.
- **Book and trade delays can differ,** because a venue may stamp or send them
  at different steps. In this example, recorded near the venue, the median
  trade took about 35 ms longer than the median book update. The file uses only
  book updates, so a burst of trades does not look like a slowdown.
- **Reconnects are left out where the recorder marked them.** When a recorder
  subscribes, the venue may send an old book, then changes and trades from
  before that. Their age is not a delay, so they do not count. Recorders write
  an empty book when they lose a connection, which is how the command knows.
  Recordings from before that, starting in December 2026 and depending on the
  venue, show a reconnect as a few very long delays.
- **It needs your own recording.** The command refuses Tardis archives, which
  hold another recorder's delays, and Databento and Pyth, which replay on the
  provider's clock. It does not fill gaps from `MARKET_DATA_FALLBACK_ROOT`.
- **It needs precise venue times.** Most on-chain recordings, and some venues,
  have none. Where a venue stamps messages in whole seconds, delays can read up
  to 1 s too long: the command warns, and writes no file if the book is stamped
  that way.

## Data And Config

- `--market-data-root`: the local market-data tree. Defaults to
  `MARKET_DATA_ROOT`, then legacy `DATA_DIR`, then `data`.
- Replay finds the instrument's market directory from its segments'
  `market_definition` headers, else the market directories' sidecars
  (`legacy-market.json`). There is no market config to pass; see
  [market definitions](../architecture/market-definitions.md#older-segments-sidecars).

- A window with no updates for the instrument exits with an error. A window
  with data but no filter match exits successfully after the replay header.

## Choosing A Tool

| Need | Tool |
| --- | --- |
| Normalized updates and the resulting book | `feed_replay` |
| A table of sampled signal values, lookaheads, or model-fitting data | [Signal sampling](signal-sampling.md) |
| Step through a signal graph, books, and optional simulation actions/fills in a browser | [Signal Viewer](signal-viewer.md) |
| Actor decisions, exchange simulator responses, and PnL | Strategy simulation |

## Troubleshooting

- **No market data**: check the instrument spelling (`KURU2.MONUSDC`,
  `OKX.XAUUSDTP`), date, and data root.
- **Too noisy**: start with `--type bbo_price`, then widen to `--type bbo` or
  `--type all` around the suspicious timestamp.
- **A signal sampling row looks wrong but feed replay looks right**: inspect
  the same window in Signal Viewer. The issue is more likely signal callback
  timing, validity propagation, sampling, or lookahead than feed parsing.
