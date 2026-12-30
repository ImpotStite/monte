# Gum Perps Market Data

Live-only order book images and trades for Gum's USDC perpetual futures.

[Gum](https://github.com/jupnet/gum-perp-sdk) is an exchange on the Jupnet chain. It lists **perpetual futures** (contracts that follow an asset's price and never expire) on crypto assets and on some stocks. The chain matches the orders. A public API relays the resulting book and trades, and that API is what we record.

Use these recordings for replay, signal sampling and live Signals. Monte cannot trade on Gum or simulate trading there yet. See [Simulation](#simulation).

| | |
| --- | --- |
| **Products & IDs** | USDC perpetuals (`BTC` → `GUM.BTCUSDCP`, `NVDA` → `GUM.NVDAUSDCP`) |
| **Book** | `orderbook` sends the whole visible book after it changes, up to 100 price levels per side. No sequence numbers. The Engine keeps every level it receives |
| **Trades vs. book** | **Book leads**. The image that shows a trade usually arrives 1–12 ms before the trade itself, so the Engine never subtracts trades from the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** for the book: one image can reflect several changes, about 100 ms apart on active markets. **Yes** for trades: one row per fill |
| **Same-event correlation** | **Trades only**. Fills from one transaction share a `tradeId`. Nothing links a trade to a book image |
| **Venue time ⇒ distinct event** | **No**. Chain time has a resolution of one second, so many events share it |
| **Clock** | Replay on `receivedTimestampNs`. Chain time and server send time are preserved. `supports_venue_time`: **no** |
| **Seeding & backfill** | Every image is a complete starting book, live and in replay. Live-only, no backfill |
| **Simulation & trading** | Signals only. No simulator queue model and no order entry |
| **Units** | Base units (`0.5` means 0.5 BTC). No `instrument-metadata.json` entry needed |
| **Config hot-reload** | Yes for additions, checked every 60 s by default. Restart to remove markets. Removed markets count toward the 100-market limit until then, and additions that would pass it are refused |
| **Tardis support** | No |

::: warning Watch out
- **A lost trade leaves no trace.** Trades carry no sequence number, so neither the recorder nor replay can tell that one is missing. The next image repairs the book after a disconnect, but trades that happened in between are lost.
- **Images miss short-lived orders.** An order placed and filled between two images appears in neither. In our sample about 5% of trades happened at a price that no nearby image showed.
- **A trade can arrive late.** After Gum restarts a server, it resends the trades it missed. They can arrive several seconds after they happened, behind newer ones. Gum sends no trade history on subscribe. The recorder accepts late prints even at startup, regardless of `INITIAL_LOOKBACK_SECONDS`. Replay keeps receive order.
- **Venue time cannot order events.** It is in whole seconds. Use receive time to decide what a strategy could have known.
- **Liquidations are not marked.** The trade message has no field for a forced close, and Gum's documentation does not say whether `trades` includes them.
:::

## How the Feed Works

### Instruments

A market's native ID is its Gum symbol, such as `BTC`. The recorder looks it up in `GET /markets` at startup and names it `GUM.<SYMBOL>USDCP`: the symbol, then `USDC` because prices, fees and collateral are all in USDC, then `P` for perpetual.

The recorder refuses to start if a market is missing, is listed twice or has a `status` other than `active`. It also checks that Gum's published price tick (the smallest price increment) and quantity step (the smallest size increment) agree with the lot sizes the chain uses. A mismatch would mean that we had misread the market's units.

Every segment header carries the market's definition: its address, tick, step, minimum order quantity and value, and lot sizes. Prices are in USDC per base unit.

### Book

Each `orderbook` message replaces both sides of the book. For example, suppose the bids are 3 at $100 and 1 at $99. If the next image lists only 2 at $100, one unit left the $100 level and the $99 level is gone.

The recorder asks for the deepest tier (`depth: 100`) and for the fastest updates (`updateMs: 0`). The visible book is often shallower than 100 levels. In our sample a side held 19 to 67.

Gum's documentation says `updateMs: 0` sends every change. In practice the median wait between images was about 100 ms on six of the seven markets we sampled, so each image is the net result of everything since the last one.

An image can be a little old when we first subscribe, because Gum sends its cached book. The largest age in our sample was 557 ms. After that, 99% of images were sent within 1 ms of the change.

### Trades and book alignment

Each `trades` message is one **fill**: a match between one resting order and one incoming order. `side` is the side of the **aggressor**, the trader whose incoming order took the liquidity. `Bid` is a buy and `Ask` is a sell. We also keep both trading accounts. The buyer is the aggressor of a buy, and the seller is the aggressor of a sell.

One large order can fill against several resting orders. Those fills share a transaction signature, which we store as `tradeId`. It identifies the transaction and not the fill, so do not use it to remove duplicates. [AggressorTradeImpulse](../../signals/aggressor-trade-impulse.md) groups consecutive fills that share that signature, aggressor account and side.

On some venues a trade reaches us before the book change it caused. There the Engine subtracts the trade from the book on arrival, so that a strategy does not quote against liquidity that is already gone. On Gum the image comes first. Subtracting the trade as well would remove the same quantity twice, so `SourceExchange::trades_lead_the_book` is `false`. See [Leading Trades](../../analysis/leading-trades.md).

::: details Measurements behind the ordering and the update rate
We recorded BTC, ETH, SOL, ZEC, HYPE, NVDA and JUP for 25 minutes from 19:29 UTC on 2026-12-23, over one connection per update rate. Both ran at the same time. For each trade we looked for an image within three seconds that removed exactly the traded quantity from the traded price. We first merged the fills that shared a transaction and a price.

| | `updateMs: 0` (used) | `updateMs: 100` |
| --- | ---: | ---: |
| Images | 63,800 | 60,916 |
| Trades | 1,149 | 1,149 |
| Trades after merging | 1,132 | 1,132 |
| Matched to an image | 911 | 890 |
| Image arrived first | 906 (99.5%) | 477 (53.6%) |
| Image time minus trade time, p5 | -12.4 ms | -7.0 ms |
| Image time minus trade time, p50 | -2.3 ms | -0.2 ms |
| Image time minus trade time, p95 | -0.7 ms | +82.8 ms |
| Age of the book when sent, p99 | 1 ms | 97 ms |

Sampling every 100 ms saves only 5% of the messages, and it holds back the image for almost half of the trades. With `updateMs: 0`, 221 merged trades had no match. In 84 cases the price level fell by a different amount within 50 ms of the trade, so the image also reflected another change. In 51 cases no image showed that price at all. In the other 86 the level did not fall within 50 ms. We have not explained those. The level may have been refilled before the next image.

All 124,716 images had both sides, unique and correctly ordered prices, and a best bid below the best ask. Every price and size was on the market's tick and step.
:::

### Clock and latency

| Archive field | Source | Resolution |
| --- | --- | --- |
| `receivedTimestampNs` | Our host, when it read the message from the socket | ns |
| `timestampNs` | Chain time: `data.timestamp` on images, `data.time` on trades | 1 s |
| `eventTimestampNs` | When Gum's server sent the message (`ts`) | 1 ms |

In the sample above, a message reached the test machine a median of 37 ms after Gum's server sent it (p99 43 ms for images). This includes any difference between the two clocks, and a production host will see a different delay. The server's send time was 0.1 to 1.5 seconds later than chain time (median 0.7 s). Most of that spread comes from chain time being rounded down to a second.

## Gaps and Validity

- **Seeding.** The Feed waits for an image. The first one is a complete book, so there is no warm-up. See [Feed Validity](../../architecture/feed-validity.md).
- **Connection loss.** The recorder writes and publishes an empty book for each market, which makes the Feed invalid until the next image. It then [reconnects in process](../../operations/recorder-setup/README.md#reconnects) and subscribes again. A close frame, a socket error or 60 seconds without any message counts as a loss. Gum closes a connection that reads too slowly.
- **Refused subscription.** The recorder exits with an error. Otherwise it would silently leave that market out.
- **One quiet market.** The recorder pings the server every 20 seconds, and the replies keep the connection alive even if one market's book stops. The recorder warns once per market after 30 seconds without an image. The next image resets the warning. A quiet book may simply be unchanged, so the recorder keeps the other subscriptions running. Compare the last image with `GET /orderbook/{symbol}?depth=100` and check a second subscription before restarting. A live strategy independently marks the Feed [stale](../../architecture/feed-validity.md#silent-feeds) after its silence limit (30 seconds by default). Trades cannot clear that hold. Across all 13 markets, the longest wait between images in a 12-minute recording was 5.3 seconds. We have not measured stock perpetuals outside US trading hours.
- **Lost messages between the recorder and a strategy.** The Feed stays invalid for at least 10 seconds and until the next image. See [Gapped](../../architecture/feed-validity.md#gapped).

To check whether a recording is missing trades, compare it with `GET /trades/{symbol}`, which returns the last 100 for a market.

## Simulation

[Strategy simulation](../../concepts/simulator-fill-model/README.md) is **not supported** for Gum, on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The simulator rejects any `GUM` instrument.

To decide when a simulated order fills, the simulator needs to estimate how many orders are ahead of it at the same price. We have not yet measured how Gum's book and trades should feed that estimate. Venue time would not help, because a resolution of one second cannot say which event came first. You can still use Gum as a Signal in a simulation that trades elsewhere.

The default fees are recorded for when a model exists: 0.5 bps for a resting order and 3.5 bps for an aggressor (1 bp is 0.01% of the trade's value). `GET /markets` returned these for all 13 markets on 2026-12-23. The venue's documentation does not describe the fields.

[Funding](../../operations/data-backfill/README.md#perpetual-funding), the periodic payment between holders of long and short perpetual positions, is not archived for Gum.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for supervision, shared settings and segment registration.

### Configuration

Upgrade live consumers before starting the recorder so they can decode the Gum trade payload. Add this entry to `recorders` in `production-services.json`.

```json
{
  "name": "gum",
  "binary": "gum_recorder",
  "instruments": [
    { "symbol": "BTC" },
    { "symbol": "ETH" },
    { "symbol": "SOL" }
  ]
}
```

One recorder can hold up to 100 markets. Gum allows 200 subscriptions per connection and each market needs two. Deployment and the recorder both check the limit.

| Variable | Default | Purpose |
| --- | --- | --- |
| `GUM_REST_URL` | `https://api.gum.ag/perps` | Market definitions from `/markets` |
| `GUM_WS_URL` | `wss://api.gum.ag/perps/ws` | Book and trade subscriptions |

::: details Try the recorder locally
Run from the repository root. This records one minute to a temporary directory and does not register the segments.

```bash
workdir=$(mktemp -d)
printf '%s\n' '{"instruments":[{"symbol":"BTC"}]}' > "$workdir/instruments.json"
MARKET_DATA_ROOT="$workdir/data" \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS="$workdir/instruments.json" \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin recorder -- gum
```
:::

### Output

```text
MARKET_DATA_ROOT/gum/perp/events/<symbol>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

Images and trades share one stream, in the order we received them. Production uses `SEGMENT_SECONDS=900`. The [Avro schema](../../../crates/market_data/schemas/gum_market_event.avsc) lists every field.

::: details How we checked the recorder
On 2026-12-23 we recorded all 13 listed markets for 12 minutes, across a segment boundary at 20:00 UTC, while a second connection captured the raw messages. All 52,177 images and 831 trades matched between the two. The 629 trades still available from `GET /trades/{symbol}` matched as well, with none missing or extra. About 97% of trades printed on the aggressor's side of the preceding midpoint. The rest came with an image 25 to 305 ms old in a moving market.

To check a recording, replay a short window of trades. Each fill shows its transaction signature and the buyer and seller account IDs. Fills with the same signature can have different prices.

```bash
cargo run -q -p monte-market-data --bin feed_replay -- \
  --market-data-root tests/fixtures/market_data --instrument GUM.ZECUSDCP \
  --date 2026-12-23 --start-time 20:05:58 --stop-time 20:06:02 --type trade
PYTHONPATH=src python3 -m unittest tests.test_gum_signal_sampling
```

The first three trade packets in that window show why a packet count can understate the number of fills.

| Receive time (UTC) | Updates | Aggressor fills (ZEC at USDC per ZEC) |
| --- | ---: | --- |
| 20:05:58.997157 | 2 | Sell 0.008 at 721.53 and 0.010 at 721.51 |
| 20:05:59.612004 | 1 | Sell 0.010 at 721.33 |
| 20:06:01.677261 | 2 | Buy 0.008 at 721.12 and 0.002 at 721.13 |

The full 70-second fixture contains 708 messages in 703 packets. The hourly statistics calculation over this short window should count 13 fills totalling 0.113 ZEC and 81.53798 USDC. The recording predates the optional `lastUpdatedMs` field, so its book cache age is unknown.
:::

::: details Wire mapping
| Wire field | Avro field | Notes |
| --- | --- | --- |
| `ts` | `eventTimestampNs` | ms → ns |
| `data.symbol` | `pair` | Native symbol |
| `data.timestamp`, `data.time` | `timestampNs` | s → ns |
| `data.bids`, `data.asks` | `payload.bids`, `payload.asks` | Every level of the image |
| `data.side` | `payload.side` | `Bid` → `Buy`, `Ask` → `Sell` |
| `data.price`, `data.size` | `payload.price`, `payload.size` | |
| `data.txid` | `payload.tradeId` | Shared by the fills of one transaction |
| `data.tradingAccounts` | `payload.buyer`, `payload.seller` | In that order |
| — | `sourceSequence` | Always `null` |
| `data.lastUpdatedMs` | `lastUpdatedMs` | The age of the book when sent, 0 or 1 ms on 99% of images |
:::

### Venue documentation

- [WebSocket API](https://github.com/jupnet/gum-perp-sdk/blob/main/docs/WEBSOCKET_API.md): subscriptions, limits and close codes
- [REST API](https://github.com/jupnet/gum-perp-sdk/blob/main/docs/REST_API.md): `GET /markets` and `GET /trades/{symbol}`
