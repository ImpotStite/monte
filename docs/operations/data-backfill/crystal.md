# Crystal

Recording, backfill, and replay for `CRYSTAL.<symbol>` markets. Read
[Data Backfill](README.md) first for the shared backfill flow.

- **RPC needs:** historical `eth_call` pinned by block hash (EIP-1898) and
  `eth_getLogs`.

## Contents

- [Configuration](#configuration)
- [Recording](#recording)
- [Replay and limits](#replay-and-limits)
- [Implementation and validation](#implementation-and-validation)

## Configuration

- **Recorded instruments** list market addresses. The recorder reads each
  market's token decimals and scale factor from the router and writes them
  into every segment's header.
- **MON/USDC** (`0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`) has 18 base
  decimals, 6 quote decimals, and scale factor `1000000000000000000000`.
- **`CRYSTAL_DISTANCE`** limits the **ticks** (discrete integer steps on the
  market's price grid) searched on each side; **`CRYSTAL_MAX_LEVELS`** limits
  book depth. Buckets use `interval=1` to preserve individual prices.
- **Keep distance below the current bid tick index.** The current contract
  computes `bid_tick - CRYSTAL_DISTANCE` on unsigned integers without an
  underflow check, so a distance larger than the current bid tick wraps around.
  The decoder rejects a nonzero best bid with no bid levels.

## Recording

Crystal runs on the shared on-chain engine. Windows, book snapshots, resume,
the spool, the live stream, and the general backfill advice (parallel runs,
RPC retries, `.partial` files) are as in
[Recording](../../architecture/recording.md#on-chain-backfill-notes) and the
[on-chain engine spec](../../reference/market-data-spec/onchain-engine.md).
Specific to Crystal:

- **The router receives all calls and log filters.**
- **Snapshots walk the chain.** Book snapshots walk the on-chain order queues,
  so backfills need state for historical blocks, and every restart re-seeds by
  walking the chain at the newest snapshot's block.
- **Log spans:** the RPC rejects `eth_getLogs` spans much larger than the
  default `BATCH_BLOCKS` of 100.

### Bounded backfill

`END_BLOCK` is inclusive and must already be finalized:

```sh
echo '{"instruments": [{"market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc"}]}' \
  > /tmp/crystal-instruments.json
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/crystal-instruments.json \
MARKET_DATA_SEGMENT_SPOOL=none \
RPC_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=100000 END_BLOCK=199999 \
cargo run --release -p monte-market-data-recorder --bin recorder -- crystal
```

- **`MARKET_DATA_SEGMENT_SPOOL` is required.** Set it to `none` (and register
  the files afterwards) if the per-file uploader would be too slow.

### Follow mode

- **Setup:** omit `END_BLOCK`. The block websocket is `RPC_WEBSOCKET_URL`
  (or `CRYSTAL_RPC_WS_URL`), `wss://rpc.monad.xyz` by default.
- **Latency:** each block is recorded as soon as it is finalized, about
  0.65 s after proposal.
- **Live stream:** `md.crystal.<symbol>.default`, for example
  `md.crystal.monusdc.default`.

### Storage

Segments are stored under `crystal/incremental/<market_address>/YYYY/MM/DD/`
and `crystal/snapshot/<market_address>/YYYY/MM/DD/`; see the
[Crystal recorder spec](../../venues/market-data/crystal.md).

## Replay and limits

- **Use it like any instrument:** `CRYSTAL.MONUSDC` (or another recorded
  instrument) works with the existing historical reader, signal sampling, or
  simulator. Replay reads the market from its segments' headers, else its
  market directory's sidecar.
- **Order-by-order replay:** it seeds each market's per-order book from the
  newest book snapshot at or before the requested start, then applies the
  archived `OrdersUpdated` and `Fill` events after that snapshot's block in
  chain order (`block_number`, then `log_index`). Each log is read from only
  the first file that contains it.
- **Units:** stored bid sizes are in quote units rather than base units; replay
  divides by price to convert them to base units (for example, on `MON/USDC`, a
  bid storing `100 USDC` at `$0.50` becomes `200 MON`).
- **Fills:** each `Fill` is one **maker fill** (a resting limit order on the
  book being filled) and replays as a trade against that order. The aggregate
  `Trade` log is dropped, so volume is not counted twice.
- **CLOB only:** Crystal is a hybrid DEX combining a **CLOB** (Central Limit
  Order Book) with an **AMM** (Automated Market Maker liquidity pool); Monte
  only replays the order book, so AMM depth is absent.

## Implementation and validation

- **ABI:** the singleton router ABI in
  [Crystal-Contracts at 0c0ecd7](https://github.com/CrystalExch/Crystal-Contracts/tree/0c0ecd74f87e479a6b9087e5a434aa59092c38b4)
  and the
  [methods reference](https://docs.crystal.exchange/developer-resources/smart-contract-methods/crystal).
- **Router:** the configured Monad mainnet router is
  `0x508254c838B2e936B0631440c5C6E3AB3a4a98BD`. Its `getMarketByTokens`
  lookup returns MON/USDC market `0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`.
- **RPC checks:** read-only checks confirmed chain ID 143, deployed router
  code, the market scale factor, and token decimals. At block 106363482 the
  block-hash book snapshot call and log query succeeded; the book had no
  resting orders and that block had no MON/USDC trade events. The raw response
  is in `tests/fixtures/crystal_monusdc_live_block.json`.

Test coverage:

| Coverage | Where |
| --- | --- |
| Synthetic ABI decoding and a 210-block archive/replay round trip | `crates/market_data/src/crystal/tests.rs` |
| A recorded mainnet empty-book response | `tests/fixtures/crystal_monusdc_live_block.json` |
| A 2,085-block mainnet archive around the first MON/USDC trade, sampled into 601 rows | `tests.test_crystal_signal_sampling` |
| A busy ten-minute mainnet archive (1,954 placements, 1,951 cancellations, 51 fills), sampled into 809 rows | `tests.test_crystal_event_signal_sampling` |
| Decreases, replacements, deferred order updates, and deep liquidity moving into view; the oracle for the event decoder's Rust tests | `tests/fixtures/crystal_event_book.json` (synthetic) |
