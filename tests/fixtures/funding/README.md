These are the three public BTC funding histories for 2026-10-22 UTC, downloaded
with `funding_sync`. Each day covers the Binance simulation fixture's 13:35 UTC
window. To reproduce, run from the repository root with an empty destination.

```bash
for id in BINANCE.BTCUSDTP BYBIT.BTCUSDTP HYPERLIQUID.BTCUSDCP; do
  MARKET_DATA_ROOT=tests/fixtures/funding/univ MARKET_DATA_SEGMENT_SPOOL=none \
    cargo run --bin funding_sync -- --instrument "$id" \
      --start-ns 1792627200000000000 --end-ns 1792713600000000000
done
```

Compare decoded settlements. Avro sync markers are random and the market
definitions reflect the venue metadata available when the files were written.
