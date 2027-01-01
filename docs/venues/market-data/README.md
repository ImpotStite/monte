# Market Data Venues

Each page covers one venue's public market data: what we record, how its
instrument IDs work, how its book and trades behave, and how to run its
recorder.

- How recorders are configured and run on a host:
  [Live Recording Setup](../../operations/recorder-setup/README.md).
- How segments are stored and replayed:
  [Market Data Storage and Replay Specification](../../reference/market-data-spec/README.md).

| Venue | Matching | Matching engine | Book granularity | Trades vs. book | Backfill | Simulatable | Order entry |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [Kuru (KURU2)](kuru2.md) | Monad | N/A | Order by order | Atomic | Yes (RPC / ClickHouse) | Yes (OrderByOrder) | [Yes](../order-entry/kuru2.md) |
| [HelloTrade](hellotrade.md) | Off-chain (Monad) | Tokyo | Levels (images) | Trades lead | Live-only | Yes (Levels) | [Yes](../order-entry/hellotrade.md) |
| [Crystal](crystal.md) | Monad | N/A | Order by order | Atomic | Yes (RPC) | Yes (OrderByOrder) | [Yes](../order-entry/crystal.md) |
| [Aero Slipstream](slipstream.md) | Base, Elysium | N/A | Levels (AMM curve) | Atomic | Yes (RPC) | Signals only | No |
| [Aftermath Perps](aftermath-perps.md) | Sui | N/A | Order by order | Atomic | Yes (gRPC / GraphQL) | Yes (OrderByOrder) | [Yes](../order-entry/aftermath-perps.md) |
| [Arcus](arcus.md) | Off-chain | Unknown | Levels (top 100 diffs) | No local cleaning | Live-only | Yes (Levels) | [Yes](../order-entry/arcus.md) |
| [Aster](aster.md) | Off-chain | Unknown | Levels (diffs) | No local cleaning | Yes ([CryptoHFTData](cryptohftdata.md)) | Signals only | No |
| [ATLAS](atlas.md) | Off-chain (Zero) | Tokyo | Levels (diffs + BBO) | Sequence-gated | Live-only | Yes (Levels) | [Yes](../order-entry/atlas.md) |
| [Based (Atlas)](based.md) | Off-chain (Zero) | Tokyo | Levels (diffs) | No local cleaning | Live-only | Yes (Levels) | [Yes](../order-entry/based.md) |
| [Binance](binance.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs + BBO) | Book leads | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/binance.md) |
| [Bitget](bitget.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs + BBO) | No local cleaning | Yes ([Tardis](tardis.md)) | Yes (Levels) | No |
| [Bullet](bullet.md) | Bullet (Solana rollup) | Tokyo | Levels (top 100 diffs + snapshots) | Trades lead | Yes (`data.bullet.xyz`) | Yes (Levels) | No |
| [BULK](bulk.md) | BULK | Unknown | Levels (`l2Delta`, no sequence) | No local cleaning | Live-only | Signals only | No |
| [Bybit](bybit.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | Trades lead | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/bybit.md) |
| [Coinbase](coinbase.md) | CEX | N. Virginia (AWS `us-east-1`) | Levels (diffs) | No local cleaning | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/coinbase.md) |
| [Crypto.com (CDC)](cdc.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | Trades lead | Yes ([Tardis](tardis.md)) | Yes (Levels) | No |
| [EdgeX](edgex.md) | Off-chain | Unknown | Levels (depth 200) | Trades lead | Live-only | Yes (Levels) | [Yes](../order-entry/edgex.md) |
| [Extended](extended.md) | Off-chain (Arc) | Tokyo (AWS `ap-northeast-1`) | Levels (diffs + BBO) | No local cleaning | Live-only | Yes (Levels) | [Yes](../order-entry/extended.md) |
| [Gate](gate.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | Book leads | Yes ([Tardis](tardis.md)) | Yes (Levels) | No |
| [Gum Perps](gum.md) | Jupnet | Unknown | Levels (images, 100 per side) | Book leads | Live-only | Signals only | No |
| [Hyperliquid](hyperliquid.md) | Hyperliquid | Tokyo (AWS `ap-northeast-1`, validators) | Levels (`l2` + `bbo`) | Book leads | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/hyperliquid.md) |
| [Kalshi](kalshi.md) | Off-chain | US East | Levels (diffs + 1m snapshots) | Book leads (perpetuals) | Live-only | Yes (Levels, provisional) | [Yes](../order-entry/kalshi.md) |
| [Kraken](kraken.md) | CEX | London (Equinix) | Levels (diffs) | Trades lead | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/kraken.md) |
| [Kraken Futures](kraken-futures.md) | CEX | Unverified | Levels (diffs) | Mixed | No | Yes (Levels) | [Yes](../order-entry/kraken-futures.md) |
| [KuCoin](kucoin.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | No local cleaning | Yes ([Tardis](tardis.md)) | Yes (Levels) | No |
| [Lighter](lighter.md) | Lighter | Tokyo | Levels (diffs + BBO) | Book leads | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/lighter.md) |
| [OKX](okx.md) | CEX | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | Trades lead | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/okx.md) |
| [Pendle V2 AMM (PENDLE)](pendle.md) | many | N/A | Levels (AMM curve) | Atomic | Yes (RPC) | Yes (PendleAmm, IOC only) | No |
| [Pendle LOB](pendle-lob.md) | Off-chain (many) | N/A | Levels (images) | No local cleaning | Live-only | Yes (PendleLob) | No |
| [Phoenix Eternal (PHOENIX)](phoenix.md) | Solana | N/A | Levels (end-of-slot L2 images) | No local cleaning | Yes (`history/v1/`) | Yes (Levels) | [Yes](../order-entry/phoenix.md) |
| [Polymarket](polymarket.md) | Polygon | London (AWS `eu-west-2`) | Levels (diffs) | Book leads | Yes ([Tardis](tardis.md)) | Yes (Levels) | [Yes](../order-entry/polymarket.md) |
| [Ondo Perps](ondo.md) | Off-chain | Unknown | Levels (100 per side) | Trades lead | Live-only | Yes (Levels) | [Yes](../order-entry/ondo.md) |
| [QFEX](qfex.md) | Off-chain | Tokyo (AWS `ap-northeast-1`) | Levels (500 ms snapshots) | Trades lead | Live-only | Yes (Levels) | [Yes](../order-entry/qfex.md) |
| [Travix](travix.md) | Off-chain (Monad) | Tokyo (AWS `ap-northeast-1`) | Levels (diffs) | No local cleaning | Live-only | Yes (Levels) | [Yes](../order-entry/travix.md) |
| [Uniswap v3 (UNIV3)](univ3.md) | many | N/A | Levels (AMM curve) | Atomic | Yes (RPC) | Yes (CLMM) | [Yes](../order-entry/univ3.md) |
| [Uniswap v4 (UNIV4)](univ4.md) | many | N/A | Levels (AMM curve) | Atomic | Yes (RPC) | Yes (CLMM) | [Yes](../order-entry/univ4.md) |
| [Upbit](upbit.md) | CEX | Seoul (AWS `ap-northeast-2`) | Levels (images) | No local cleaning | Yes ([Tardis](tardis.md)) | Yes (Levels) | No |
| [NASDAQ](nasdaq.md) (via Databento) | Off-chain | Carteret, NJ (Equinix NY11) | Top of book, levels, order by order | No local cleaning | Yes (Databento) | Signals only | No |
| [NYSE](nyse.md) (via Databento) | Off-chain | Mahwah, NJ | Levels, order by order | No local cleaning | Yes (Databento) | Signals only | No |
| [NYSE Arca](arca.md) (via Databento) | Off-chain | Mahwah, NJ | Levels, order by order | No local cleaning | Yes (Databento) | Signals only | No |
| [Cboe BZX (BATS)](bats.md) (via Databento) | Off-chain | Secaucus, NJ (Equinix NY5) | Levels, order by order | No local cleaning | Yes (Databento) | Signals only | No |
| [Cboe EDGX](edgx.md) (via Databento) | Off-chain | Secaucus, NJ (Equinix NY5) | Levels, order by order | No local cleaning | Yes (Databento) | Signals only | No |
| [IEX](iex.md) (via Databento) | Off-chain | Weehawken, NJ (NJ2) | Top of book | No local cleaning | Yes (Databento) | Signals only | No |
| [Databento blended markets](databento.md) (`EQUS.MINI`) | Off-chain | N/A (blended) | Top of book | No local cleaning | Yes (Databento) | Signals only | No |
| [Pyth Pro](pyth.md) *(price feed)* | Off-chain | N/A | Top of book (aggregate, no sizes) | No trades | Yes (Pyth Pro) | Signals only | No |
| [Kuru](kuru.md) *(retired; archived data only)* | Monad | N/A | Order by order | Atomic | Archived only | Yes (OrderByOrder) | No |

[Tardis.dev](tardis.md) provides historical backfills for 13 crypto venues. Replay can use its archive to fill gaps in primary recordings for 11 of them. [CryptoHFTData](cryptohftdata.md) provides separate historical backfills for Aster USD-M perpetuals (no automatic fallback).

*Matching engine locations reflect public venue documentation, AWS IP ranges, or latency probes and can change when venues migrate infrastructure. `N/A` marks on-chain venues, multi-venue composites, and price-feed aggregators.*

- **Book granularity:** **Order by order** (L3) tracks individual resting orders and their FIFO queue position; **Levels** (L2) aggregates total size at each price (as full **images** or incremental **diffs**); **Top of book** (BBO) carries only the best bid and ask; **Levels (AMM curve)** discretizes continuous automated-market-maker liquidity into synthetic price levels.
- **Trades vs. book:** off-chain venues publish trades and book updates on separate streams that race each other. **Trades lead** means a trade print typically arrives before the book drop reflecting it, so the Engine locally cleans the traded depth ([Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades)); **Book leads** means the book drop arrives first (no local cleaning, and the simulator accounts for the lead); **No local cleaning** leaves the book untouched on trades; **Atomic** on-chain feeds deliver fills and depth reductions together in one transaction.
- **CLMM:** concentrated-liquidity automated market maker (Uniswap v3/v4, Slipstream), where liquidity providers supply funds across bounded price ranges rather than discrete limit orders.
- **New to trading or Monte's market-data model?** Start with the [Trading & Market-Making Primer](../../trading-primer.md) and [Market Data Concepts](../../concepts/market-data.md).
