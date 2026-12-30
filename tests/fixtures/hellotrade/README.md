# HelloTrade public-feed recording

`messages.jsonl` records a one-minute unauthenticated production WebSocket session
from `wss://marketdata.app.hello.trade/ws` on 2026-09-21. Each line preserves the
server message and the local nanosecond receive timestamp. Subscriptions cover
BTC, ETH, SOL, QQQ, SPY, NVDA, TSLA, EWY, AMZN, XAU and XAG, with 20-level book
snapshots at the documented 100 ms interval and recent/live trades.

This is the wire-behavior baseline preceding the parser implementation. Book
levels contain bid/ask prices and quantities. Trades contain price and unsigned
quantity: the feed does not supply aggressor side or trade IDs. Zero quantities
mark the end of the initial trade snapshot; negative quantities are corrections.

Sources:

- https://docs.hello.trade/developer-tools/websocket-api/market-data/partial-order-book
- https://docs.hello.trade/developer-tools/websocket-api/market-data/live-trades

## Expected output

`signals.csv` is the 269-row end-to-end sample table generated from this wire
recording through the production HelloTrade recorder. It samples every book
snapshot and normalized live trade, with BP, BQ, AQ, AP, signed trade quantity,
and trade price. Initial trade history and snapshot-end markers produce no
trade signals. Each instrument's replay ends at its segment's window end, so
its last event is included.
HelloTrade trades lead its book, so each live trade row also counts as a book
update (`book` is 1): the feed takes the trade off its level, and the row's BBO
is that cleaned book, which the next image confirms.
Every recorded book value, trade price, and trade quantity magnitude has been
checked against the original wire message with the same receive timestamp.

## Run

```sh
PYTHONPATH=src python3.12 -m unittest tests.test_hellotrade_signal_sampling
```

The test builds `recorder` and `signal_sampling` in debug mode itself.

The test rewrites the CSV when its output changes, and fails. Review every
changed row against `messages.jsonl` before committing it.

## Cancellation coverage

The cancellation regression test inserts synthetic negative-quantity copies
immediately after positive trades in `messages.jsonl`, covering initial history
and live prints across symbols. The recorder retains these corrections and emits
status diagnostics. Replay skips them with a warning and must reproduce all 269
rows of `signals.csv` exactly, including book context and signed trade impulses.
`messages.jsonl` and `signals.csv` themselves remain unchanged.
