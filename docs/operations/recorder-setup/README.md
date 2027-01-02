# Live Recording Setup

> **Setting up a production host?** Use [Deployment](../deployment.md) to
> generate and install recorder systemd units from `production-services.json`,
> and [Recorded instruments](../deployment.md#recorded-instruments) to add or
> change markets. Use **this page** to understand the recorder runtime contract,
> environment variables, manual smoke tests, and supervision rules.

Related docs:
- [Recording](../../architecture/recording.md) — why the recording contract is
  shaped this way.
- [On-chain Venue Recording](onchain.md) — shared setup for KURU2, Crystal,
  PENDLE, SLIPSTREAM, UNIV3, and UNIV4 recorders.
- [Chain Event Stream Integration](chain-event-stream.md) — connecting a
  custom block-and-log listener via `ONCHAIN_EVENT_STREAM_URL`.
- [Finalizer And Repair](repair.md) — recovering files left open by a crash.
- [Data Backfill](../data-backfill/README.md) — backfilling on-chain venues,
  Databento, and Pyth Pro.
- [Host Tuning](../host-tuning.md) — CPU weights, CPU isolation, and off-thread
  segment compaction.

## Contents

- [Which Venues Can Re-fetch](#which-venues-can-re-fetch)
- [Shared Environment](#shared-environment)
  - [Config refresh](#config-refresh)
  - [Compression level](#compression-level)
- [Venues](#venues)
- [Build And Smoke Test](#build-and-smoke-test)
- [Recording Contract](#recording-contract)
- [Busy Polling And CPU Pinning](#busy-polling-and-cpu-pinning)
- [Direct Socket](#direct-socket)
  - [Direct Ring Size](#direct-ring-size)
  - [Direct Waker](#direct-waker)
- [Log Format](#log-format)
  - [Log Events](#log-events)
- [Supervision Checklist](#supervision-checklist)
- [Replay Readiness](#replay-readiness)

## Which Venues Can Re-fetch

| Venues | Missed data |
| --- | --- |
| Arcus, ATLAS, Based, Binance, Bitget, BULK, Bullet, Bybit, CDC, Coinbase, EdgeX, Extended, Gate, HelloTrade, Hyperliquid, Kraken, KuCoin, Lighter, OKX, PENDLELOB, Polymarket, QFEX, Travix, Upbit *(live-only)* | Any downtime leaves a permanent gap unless an independent recording covers it. Treat every restart as a data-gap event. |
| Aftermath Perps, Crystal, KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4 *(on-chain)* | Backfillable from chain RPC (blocks on EVM; checkpoints on Sui for Aftermath Perps); see [market data spec](../../reference/market-data-spec/README.md). |
| Databento | Backfillable from Databento's historical API. |
| Pyth Pro | Backfillable from Pyth Pro's REST history (`price/range`). |

- **Kuru (v1)** is retired and no longer recorded (archived segments still
  replay).
- See [Data Backfill](../data-backfill/README.md) for backfill commands.

## Shared Environment

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MARKET_DATA_ROOT` | Yes | — | Root directory for segments (`<root>/<venue>/...`). Legacy fallback: `DATA_DIR`. |
| `MARKET_DATA_SEGMENT_SPOOL` | Yes | — | Spool directory announced on segment finalization. Set to `none` for unregistered runs (e.g. smoke tests). |
| `MARKET_DATA_RECORDED_INSTRUMENTS` | Yes *(per unit)* | — | Path to a JSON file listing the unit's native venue IDs. Set per unit — **never** in a shared env file. Generated units set this from `recorders[].instruments` ([Recorded instruments](../deployment.md#recorded-instruments)). |
| `AVRO_CODEC` | No | `zstandard` | Compression codec: `zstandard`, `zstd`, `deflate`, or `null`. |
| `AVRO_ZSTD_LEVEL` | No | `3` | Zstd level `1`–`22` (startup error with any non-zstd codec). See [Compression level](#compression-level). |
| `SEGMENT_SECONDS` | No | `900` | UTC-aligned rotation window in seconds (`900` in production). |
| `RUN_SECONDS` | No | *(forever)* | Bounds a smoke test; omit for persistent recording. |
| `INITIAL_LOOKBACK_SECONDS` | No | `5` | Initial lookback window on startup where supported. |
| `MARKET_DATA_CONFIG_REFRESH_SECONDS` | No | `60` | Poll interval for hot-reloading `MARKET_DATA_RECORDED_INSTRUMENTS` (`0` disables). |
| `MONTE_LOG_FORMAT` | No | `text` | `json` writes log lines as JSON, for log search and alerts. See [Log Format](#log-format). |
| `WS_RECONNECT_LIMIT` | No | `10` | Reconnects in a row, none to a healthy connection, before a recorder that [reconnects in process](#reconnects) exits (`0` exits on the first lost connection). |

### Config refresh

Recorders marked **Yes** under *Hot-reloads* in the [venue table](#venues) check
`MARKET_DATA_RECORDED_INSTRUMENTS` for changes every 60 seconds
(`MARKET_DATA_CONFIG_REFRESH_SECONDS` or `CONFIG_REFRESH_SECONDS`; `0`
disables). The others read it only at startup.

- **Adding an instrument** needs no restart: refresh subscribes the new market
  and opens its writer automatically.
- **Restart is still required** to remove markets, point
  `MARKET_DATA_RECORDED_INSTRUMENTS` at a different path, or change websocket /
  depth settings.

### Reconnects

Arcus, Binance, Bitget, BULK, Bullet, Bybit, Coinbase, EdgeX, Gate, Gum,
Hyperliquid, KuCoin, Lighter, OKX, and Ondo recover a lost connection (closed,
reset, or silent past the recorder's limit) in process:

- **No stale book:** each market gets an empty book record at the loss; only
  the new connection's own snapshots (on Binance diff depth, a new REST
  snapshot) seed it again. It subscribes every market, hot-added ones included.
- **Two connections, one book:** Bybit and OKX read shallow and deep channels
  over separate connections and merge them. Losing either one replaces both.
  The pair counts as healthy (below) only if each connection still carried
  market data 30 s after it opened.
- **Separate trades:** Coinbase's trade connection reconnects on its own, with
  no limit, and keeps recording while the book connection is replaced. The
  rules here apply to its book connection.
- **Whole segments:** a reconnect keeps the current 15-minute segment open.
  Rotation and writer error checks continue during backoff and connection attempts.
- **Backoff:** 250 ms, 500 ms, 1 s, 2 s, 5 s, then 10 s between reconnects in a
  row, starting over after a connection that carried market data (books, book
  changes, tops of book or trades) for 30 s; pings, acknowledgements and empty
  batches do not count. After Arcus's message rate limit, or a Lighter or
  Extended handshake refused with `429`, the wait is 60 s.
- **Giving up:** after `WS_RECONNECT_LIMIT` reconnects in a row, on any other
  error, on a handshake refused with a 4xx other than `408` or `429`, or when
  the first connection fails, the recorder exits as before. A shutdown signal
  or `RUN_SECONDS` stops it at once, mid-connect or mid-backoff included.
  Even the final loss clears the books when reconnects are enabled.
  `WS_RECONNECT_LIMIT=0` preserves the original exit without a book marker.
- **Per market:** Extended also reconnects in process, separately for each
  market. It reads a market's full book, best prices, and trades over three
  connections, and losing any one replaces those three. They count as healthy
  only if, 30 s after opening, the full book still carried market data and the
  other two still received something, if only a ping: a quiet market can go that
  long without a trade. If any one market gives up, the recorder exits.

### Compression level

`AVRO_ZSTD_LEVEL` sets zstd compression (`1`–`22`, default `3`):

- **Production uses [segment compaction](../host-tuning.md#segment-compaction)**
  instead of high inline zstd levels: recorders write fast (level 3) and a
  low-priority compactor recompresses finalized segments to the archive level.
- **Inline level 19** cuts size by ~20% on exchange books at ~10× the
  compression CPU (~0.2 core across all recorders in the busiest measured
  window).
- Compression runs on writer threads at `nice 10` (never on the network
  read/publish thread); zstd decompression speed is identical across levels.
  On-chain recorders compress closed windows on a dedicated window writer thread
  ([Windows](../../reference/market-data-spec/onchain-engine.md#windows)).
  Across processes, systemd `CPUWeight` prioritizes the live path
  ([CPU weights](../host-tuning.md#cpu-weights)).

## Venues

No market config is checked in. Each recorder reads native venue IDs from its
recorded instruments file (see
[Recorded instruments](../deployment.md#recorded-instruments) for how to change
it) and embeds each market's definition in every segment header. *(Older
segments fall back to `legacy-market.json`; see
[market definitions](../../architecture/market-definitions.md#older-segments-sidecars).)*

Each venue's page has a full entry to copy, with optional fields and environment
variables. *Hot-reloads* means the recorder starts recording an added instrument
without a restart; see [Config refresh](#config-refresh).

| Venue | Binary | Required fields | Hot-reloads |
| --- | --- | --- | --- |
| [KURU2](../../venues/market-data/kuru2.md) | `kuru2_recorder` | `market_address` | No |
| [HelloTrade](../../venues/market-data/hellotrade.md) | `hellotrade_recorder` | `native_id` | No |
| [Crystal](../../venues/market-data/crystal.md) | `crystal_recorder` | `market_address` | No |
| [Aero Slipstream](../../venues/market-data/slipstream.md) | `slipstream_recorder` | `chain_id`, `pool_address` | No |
| [Aftermath Perps](../../venues/market-data/aftermath-perps.md) | `aftermath_perps_recorder` | `clearing_house_id` | No |
| [Aster](../../venues/market-data/aster.md) | `aster_recorder` | `symbol` | No |
| [ATLAS](../../venues/market-data/atlas.md) | `atlas_recorder` | `market_id` | No |
| [Arcus](../../venues/market-data/arcus.md) | `arcus_recorder` | `market` | Yes |
| [Based (Atlas)](../../venues/market-data/based.md) | `based_recorder` | `category`, `symbol` | Yes |
| [Binance](../../venues/market-data/binance.md) | `binance_recorder` | `category`, `symbol` | Yes |
| [Bitget](../../venues/market-data/bitget.md) | `bitget_recorder` | `category`, `symbol` | Yes |
| [BULK](../../venues/market-data/bulk.md) | `bulk_recorder` | `symbol` | Yes |
| [Bullet](../../venues/market-data/bullet.md) | `bullet_recorder` | `symbol` | Yes |
| [Bybit](../../venues/market-data/bybit.md) | `bybit_recorder` | `category`, `symbol` | Yes |
| [Coinbase](../../venues/market-data/coinbase.md) | `coinbase_recorder` | `product_id` | Yes |
| [Crypto.com (CDC)](../../venues/market-data/cdc.md) | `cdc_recorder` | `instrument_name` | Yes |
| [EdgeX](../../venues/market-data/edgex.md) | `edgex_recorder` | `contract_id` | Yes |
| [Extended](../../venues/market-data/extended.md) | `extended_recorder` | `market` | No |
| [Gate](../../venues/market-data/gate.md) | `gate_recorder` | `category`, `symbol` | Yes |
| [Gum Perps](../../venues/market-data/gum.md) | `gum_recorder` | `symbol` | Yes |
| [Hyperliquid](../../venues/market-data/hyperliquid.md) | `hyperliquid_recorder` | `coin` | Yes |
| [Kraken](../../venues/market-data/kraken.md) | `kraken_recorder` | `pair` | Yes |
| [Kraken Futures](../../venues/market-data/kraken-futures.md) | `kraken_futures_recorder` | `pair` | Yes |
| [KuCoin](../../venues/market-data/kucoin.md) | `kucoin_recorder` | `category`, `symbol` | Yes |
| [Lighter](../../venues/market-data/lighter.md) | `lighter_recorder` | `market_index` | Yes |
| [OKX](../../venues/market-data/okx.md) | `okx_recorder` | `inst_id` | Yes |
| [Ondo Perps](../../venues/market-data/ondo.md) | `ondo_recorder` | `market` | Yes |
| [Pendle V2 AMM (PENDLE)](../../venues/market-data/pendle.md) | `pendle_recorder` | `chain_id`, `market_address` | No |
| [Pendle LOB](../../venues/market-data/pendle-lob.md) | `pendle_lob_recorder` | `chain_id`, `market_address` | No |
| [Phoenix Eternal](../../venues/market-data/phoenix.md) | `phoenix_recorder` | `symbol` | Yes |
| [Polymarket](../../venues/market-data/polymarket.md) | `polymarket_recorder` | `token_id` | Yes |
| [QFEX](../../venues/market-data/qfex.md) | `qfex_recorder` | `symbol` | Yes |
| [Kalshi](../../venues/market-data/kalshi.md) | `kalshi_recorder` | `category`, `ticker` | No |
| [Travix](../../venues/market-data/travix.md) | `travix_recorder` | `symbol` | Yes |
| [UNIV3](../../venues/market-data/univ3.md) | `univ3_recorder` | `chain_id`, `pool_address` | No |
| [UNIV4](../../venues/market-data/univ4.md) | `univ4_recorder` | `chain_id`, `pool_id`, `currency0`, `currency1`, `fee`, `tick_spacing`, `hooks` | No |
| [Upbit](../../venues/market-data/upbit.md) | `upbit_recorder` | `market` | Yes |
| [Databento](../../venues/market-data/databento.md) / [NASDAQ](../../venues/market-data/nasdaq.md) / [NYSE](../../venues/market-data/nyse.md) / [NYSE Arca](../../venues/market-data/arca.md) / [Cboe BZX (BATS)](../../venues/market-data/bats.md) / [Cboe EDGX](../../venues/market-data/edgx.md) / [IEX](../../venues/market-data/iex.md) | `databento_recorder` | `raw_symbol` | No |
| [Pyth Pro](../../venues/market-data/pyth.md) | `pyth_recorder` | `pyth_lazer_id` | No |

Shared settings for on-chain venues (Crystal, KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4) live
in [On-chain Venue Recording](onchain.md) and
[Chain Event Stream Integration](chain-event-stream.md).

## Build And Smoke Test

Build the recorder and finalizer binaries:

```sh
cargo build -p monte-market-data-recorder --release --bins
cargo build -p monte-market-data-backfill --release --bin finalize_market_data_files
```

Run a 60-second unregistered smoke test for one venue:

```sh
echo '{"instruments": [{"coin": "MON"}]}' > /tmp/smoke-instruments.json
MARKET_DATA_ROOT=/tmp/market_data-smoke \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/smoke-instruments.json \
AVRO_CODEC=null \
RUN_SECONDS=60 \
cargo run -q -p monte-market-data-recorder --bin recorder -- hyperliquid
```

Confirm segments were written and cleanly finalized:

```sh
find /tmp/market_data-smoke/hyperliquid -name '*.avro' -type f -print
cargo run -q -p monte-market-data-backfill --bin finalize_market_data_files -- \
  --dry-run \
  --unfinalized-only \
  --root /tmp/market_data-smoke/hyperliquid
```

- The finalizer here is purely an audit and should report nothing to recover.
- Always pass `--unfinalized-only` (without it, the finalizer renames already
  finalized files to their last row).

## Recording Contract

All rotating websocket recorders and Databento keep this contract *(on-chain
venues use the shared
[on-chain recording engine](../../reference/market-data-spec/onchain-engine.md);
HelloTrade uses its own writer and currently requires the
[finalizer](repair.md) after a crash)*:

- **Explicit instruments only:** refuses missing `MARKET_DATA_RECORDED_INSTRUMENTS`,
  unknown venue IDs, or cross-category entries on single-category units.
- **Directory locking (`.writer.lock`):** exclusive lock on
  `MARKET_DATA_ROOT/<venue>` prevents concurrent writers. Single-category
  recorders (`BASED_CATEGORY`, `BINANCE_CATEGORY`, `BITGET_CATEGORY`,
  `BYBIT_CATEGORY`, `GATE_CATEGORY`, `KUCOIN_CATEGORY`, `OKX_CATEGORY`;
  Databento `DATABENTO_DATASET` + `DATABENTO_SCHEMA`) lock the venue shared and
  `<venue>/<category>` exclusively (`usdm` / `linear` / `perp` / `swap` —
  perpetual-futures categories — or Databento's namespace dir), so
  subscriptions run side by side.
- **Disconnects:** some recorders [reconnect in process](#reconnects). The
  others exit with an error when the venue closes the websocket, so systemd
  restarts them.
- **Async writers:** rows and rotations queue on bounded writer threads before
  live publishing, keeping the network thread unblocked; write/rotation errors
  stop the recorder, and clean exits flush queued rows.
- **File naming & windows (UTC epoch nanoseconds):** active files are
  `STARTNS.avro`; finalized files are `STARTNS_STOPNS.avro`. Files rotate on
  even `SEGMENT_SECONDS` boundaries (`:00`, `:15`, `:30`, `:45`), never resume
  a previous run's file, finalize on `SIGINT`/`SIGTERM`, and auto-finalize
  crash leftovers at startup (dropping torn last blocks or empty files).

In a healthy deployment, the only `STARTNS.avro` files on disk are the ones
currently open for writing.

## Busy Polling And CPU Pinning

Off by default. Websocket recorders (Based, Binance, Bitget, Bybit, CDC, Coinbase,
Gate, HelloTrade, Hyperliquid, Kraken, KuCoin, Lighter, OKX, Polymarket, Upbit) accept two
env vars that trade a dedicated core for lower latency:

- `MARKET_DATA_BUSY_POLL=1`: spins the feed thread on the socket without
  sleeping (uses 100% of one core continuously).
- `MARKET_DATA_PIN_CPU=N`: pins the feed thread to CPU `N` and moves writer,
  NATS, logging, and tokio blocking threads off `N`.

Use both together, and **isolate CPU `N`** via `busy_poll_cpu` in
`production-services.json` (see [CPU isolation](../host-tuning.md#cpu-isolation)
for systemd slice setup and core selection).

- **Prioritize shared reference feeds:** a busy-polling recorder lowers latency
  for every strategy reading that venue.
- **Measured impact:** on production hardware, median venue-write → receive
  fell from ~55–70 µs to 15–20 µs, and receive → publish from ~10–15 µs to
  4–7 µs (NATS delivery and strategy wakeup are unchanged).
- **Verification:** each recorder logs `feed thread busy polling` and
  `feed thread pinned to cpu N` at startup; an invalid or disallowed CPU fails
  startup.

## Direct Socket

Off by default. It takes a setting on the recorder, below, and one on each
strategy that should read it:
[Reading a Recorder Directly](../live-strategies.md#reading-a-recorder-directly).

A recorder's messages normally reach a strategy through the NATS server, a
separate process that adds a hop and copies each message to every subscriber.
A recorder can also put them in shared memory, which other processes on the
host read in place. The recorder writes each message once, however many
strategies read it.

Turn it on for one recorder in `production-services.json` (other keys omitted):

```json
{"name": "binance-perp", "direct_socket": true}
```

The recorder then listens at `/run/monte-md-<name>/md.sock`, here
`/run/monte-md-binance-perp/md.sock`. A strategy connects there to subscribe,
and the recorder uses the connection to wake it when there is something to
read. To run a recorder by hand, set `MARKET_DATA_DIRECT_SOCKET` to a path
instead.

- **NATS is unchanged:** it still carries every message, for LiveViewer and
  every strategy that reads it. Direct readers get theirs first.
- **Access:** only the user the recorder runs as (`monte`) can open the socket
  and the shared memory. There are no passwords, so NATS permissions don't
  apply. If you choose the path yourself, use a directory only the recorder's
  user can write to, not `/tmp`: anyone who can put a socket there first can
  send a strategy false prices.
- **Subscribing:** a reader names each subject it wants, such as
  `md.binance.btcusdtp.default`. Wildcards are refused.
- **Memory:** each subject someone reads takes 16 MiB under `/run`, however
  many read it, until its last reader leaves. Set
  [`direct_ring_mib`](#direct-ring-size) to change it. `/run` is in memory, and other
  services on the host need it too. So a subscription is refused if its ring
  would leave less than a quarter of `/run` free, or less than 1 GiB on a host
  where a quarter is more than that. Names aren't checked: a misspelled subject
  takes as much, and never delivers anything.
- **A slow reader** never holds up recording, NATS, or other readers. Once it is
  a whole buffer (16 MiB by default) behind on a subject, it is told that it
  lost messages. A strategy then cancels its orders and shuts down.
- **A recorder restart** disconnects its readers. A strategy cancels its open
  orders, reconnects by itself, and quotes again once it has a new book.
- **Upgrades:** the recorder and its readers must come from builds with the
  same protocol version. A mismatch is refused when the reader connects.
- **Verification:** the recorder logs `serving direct market data at <path>` at
  startup, and `direct reader "<name>" reads <subject>` for each
  subscription. If it can't open the socket, it logs
  `market_data.publish.direct_disabled` with the reason, and keeps recording and publishing to NATS.

### Direct Ring Size

A host whose strategies read many markets can run out of room in `/run`. At
16 MiB each, 300 subjects need 4.7 GiB; at 4 MiB, 1.2 GiB. To change the size
for one recorder, add `direct_ring_mib`:

```json
{"name": "binance-perp", "direct_socket": true, "direct_ring_mib": 4}
```

A busy instrument fills its buffer much faster than a quiet one. Give it a
larger one with `direct_ring_mib_overrides`, and the rest keep the recorder's
size:

```json
{
  "name": "binance-perp",
  "direct_socket": true,
  "direct_ring_mib": 4,
  "direct_ring_mib_overrides": {"BINANCE.BTCUSDTP": 16, "BINANCE.ETHUSDTP": 16}
}
```

- **Names:** the overrides use the instrument IDs a strategy config does. A
  deploy refuses another venue's. A misspelled one has no effect, so check the
  size the recorder logs for each subscription: `direct reader "<name>" reads
  md.binance.btcusdtp.default from a 16 MiB ring`.
- **Values:** a whole number of MiB from 4 to 256, from the recorder's next
  restart. Strategies need no change: they
  read the size from the buffer itself.
- **The cost of a smaller one:** a strategy that stalls loses messages sooner,
  and then cancels its orders and shuts down. A message over half the
  buffer never reaches direct readers. The recorder logs it as `too long for
  direct readers`, so check that log after lowering it. Whole-book messages are
  the largest: up to about 1 MB on most venues, but about 2 MB for Coinbase's
  BTC book, which barely fits at 4 MiB. Use at least 8 MiB for
  that book.
- **By hand:** set `MARKET_DATA_DIRECT_RING_MIB` for a recorder run without a
  unit, and `MARKET_DATA_DIRECT_RING_MIB_OVERRIDES` to a list such as
  `BINANCE.BTCUSDTP=16,BINANCE.ETHUSDTP=16`. An invalid value turns its direct socket off, with the reason logged;
  recording and NATS continue.

### Direct Waker

A strategy sleeps until there is something to read, and waking it takes most of
the time a direct message spends on its way. By default the recorder's feed
thread wakes a second thread, which wakes the strategy: two wakeups in a row,
and a system call on the feed thread for every message.

The direct waker is one process per host, `monte-direct-waker`, that does the
waking for every recorder with a `direct_socket`. It never sleeps: it keeps
checking whether anything new is in shared memory, and wakes the strategies that
subscribed to it. That leaves one wakeup, and none of the work on the recorder,
however many strategies read it. It takes a whole CPU core, one for the host
rather than one per strategy.

Give it an [isolated core](../host-tuning.md#cpu-isolation) at the top level of
`production-services.json` (other keys omitted):

```json
{
  "cpu_isolation": {"cpu_count": 8, "isolated_cpus": [7]},
  "direct_waker": {"cpu": 7}
}
```

- **Before turning it on**, deploy a Monte version that has the direct waker and
  restart every strategy that reads a recorder directly. An older strategy can
  miss that its recorder was killed while the waker hangs, and leave its orders
  resting until the waker is restarted.
- **Strategies need no config change**, and don't know whether there is a waker.
  Deploying this restarts the recorders, as any deploy does.
- **If it stops or hangs**, each recorder wakes its own readers again, within
  about a quarter of a second, and tries the waker again every second. Nothing
  is lost, and strategies stay connected. systemd restarts a waker that stops
  after a second, and one that hangs after about five. A strategy still notices
  if its recorder is killed while the waker hangs, because it also watches the
  recorder's process. That needs Linux 5.3 or newer. A strategy that can't watch
  it doesn't read from that recorder, with or without a waker. It logs
  `can't watch the process of the recorder` and keeps trying.
- **Many strategies on one feed** are woken one after another, a few
  microseconds each, so the last waits for those before it.
- **With `--busy-poll`**, a strategy never sleeps, so the waker doesn't make
  its messages arrive sooner. It still saves the recorder's work.
- **Verification:** each recorder logs `direct readers' waker found at
  /run/monte-direct-waker/waker.sock`, or `no waker at <path>` with the reason.
  Compare `direct_delivery_p50_us` in a strategy's status line before and after.
- **To turn it off,** remove `direct_waker` and deploy, which stops the process.
- **By hand:** run `direct_waker` with `MARKET_DATA_DIRECT_WAKER` set to a socket
  path, and set the same variable on each recorder. `DIRECT_WAKER_CPU` picks its
  core.

## Log Format

Recorders log to stderr as plain text: a message, sometimes followed by fields
such as `symbol="BTC-USDT"`. To search logs or alert on them by field,
set `MONTE_LOG_FORMAT=json` in the recorder's environment. A line logged through
[`tracing`](https://docs.rs/tracing), Rust's structured logging library, then
becomes one JSON object:

```json
{"level":"INFO","message":"recorder okx git_commit=0123456789ab exe=/opt/monte/recorder","target":"recorder","timestamp":"2027-01-01T00:00:00.000000Z","venue":"okx"}
```

- **Every JSON line** has `timestamp`, `level` and `target`, the code module that
  logged it, and nearly all have `message`. A recorder's lines also have `venue`,
  the name it was started with. Some lines add fields of their own.
- **Many lines are still plain text**, even with `json`. The [events below](#log-events),
  the startup line, and warnings from some
  libraries it uses go through `tracing`; the rest are being moved over. Until
  then, a log reader must accept both.
- **Set it in the process environment.** A value in a `.env` file is read too
  late to apply. An unknown value logs a warning and uses `text`.
- **A slow log reader does not hold up recording.** A background thread writes
  the `tracing` lines. If stderr stalls, up to 4,096 lines wait; after that, new
  ones are dropped and a warning says how many. The recorder writes the lines
  still waiting before it exits, for at most a second, but a `SIGKILL` loses them.
  Plain-text lines not yet moved to `tracing` still wait for stderr.

Every other Monte binary reads the same setting, but writes its lines directly.

If you run a recorder from your own Rust program, call
`monte_core::logging::init_for_venue("okx")` first, or install your own `tracing`
subscriber, the part that receives log lines. With neither, lines logged through
`tracing` are lost, and the recorder warns about that on stderr as it starts:

```rust
fn main() -> anyhow::Result<()> {
    let _flush = monte_core::logging::init_for_venue("okx");
    monte_market_data::feed_thread::run(monte_market_data::okx::run_from_env())
}
```

### Log Events

Match alerts on `event`, not on the message: an event keeps its name when the
message is reworded. For example, a lost connection logs:

```json
{"attempt":1,"attempt_limit":10,"category":"swap","error":"OKX swap websocket silent for 30s (fast)","event":"market_data.feed.dropped","level":"WARN","message":"connection lost; reconnecting","retry_ms":250,"target":"monte_market_data::events","timestamp":"2027-01-01T00:00:00.000000Z","venue":"okx"}
```

| Event | Level | Fields | Meaning |
| --- | --- | --- | --- |
| `market_data.feed.dropped` | WARN | `attempt`, `attempt_limit`, `category`, `connection`, `error`, `retry_ms`, `symbol`, `venue` | A connection was lost. Logged once per outage. |
| `market_data.feed.reconnect_failed` | WARN | `attempt`, `attempt_limit`, `category`, `connection`, `error`, `retry_ms`, `symbol`, `venue` | An attempt to replace it failed. |
| `market_data.feed.restored` | INFO | `category`, `connection`, `symbol`, `venue` | It was replaced. |
| `market_data.book.gap` | WARN | `category`, `channel`, `expected`, `gaps_in_a_row`, `got`, `symbol`, `unreported`, `venue` | A book update was missed. The book is unusable until a new snapshot. |
| `market_data.book.lost` | WARN | `category`, `channel`, `detail`, `gaps_in_a_row`, `reason`, `symbol`, `venue` | The recorder discarded a book for another `reason`, listed below. It is unusable until a new snapshot. |
| `market_data.book.unrepaired` | ERROR | `detail`, `symbol`, `venue` | A KURU2 book differs from the chain's, and stays in use. Logged again at each check, once per segment, until they agree. |
| `market_data.recorder.failed` | ERROR | `error`, `venue` | The recorder is exiting because of `error`. |
| `market_data.market.added` | INFO | `category`, `symbol`, `venue` | [Config refresh](#config-refresh) added a market. |
| `market_data.config.restart_required` | ERROR | `detail`, `setting`, `venue` | A changed `setting`, listed below, needs a restart. The new config was not applied. |
| `market_data.config.stat_failed` | WARN | `error`, `path` | The config file could not be checked for changes. |
| `market_data.config.refresh_failed` | ERROR | `error`, `path` | The config file changed but could not be loaded. |
| `market_data.publish.connect_failed` | WARN | `error` | Could not connect to NATS. It retries. |
| `market_data.publish.connection_dropped` | WARN | `error` | The NATS connection was lost. It reconnects. |
| `market_data.publish.failed` | WARN | `error` | A message could not be sent to NATS. |
| `market_data.publish.messages_dropped` | WARN | `dropped` | Live messages were not published: `dropped` in all since the start. Logged when that count reaches 1, 2, 4, 8 and so on. |
| `market_data.publish.disabled` | ERROR | `error` | Live publishing over NATS is off until a restart. |
| `market_data.publish.direct_disabled` | ERROR | `error` | The [direct socket](#direct-socket) could not open or stopped. It is off until a restart; NATS is unaffected. |
| `market_data.publish.serialize_failed` | ERROR | `error` | A live message could not be encoded. |
| `market_data.envelope.slow_parse` | WARN | `at`, `bytes`, `context`, `feed`, `unreported` | A reader of the live stream used its slow parser. Logged by consumers, not recorders. |
| `market_data.diagnostic.spool_failed` | ERROR | `error`, `kind`, `venue` | A diagnostic could not be saved. |

Two fields take only these values. Match on them, not on `detail`, whose
wording can change:

| Field | Value | Meaning |
| --- | --- | --- |
| `reason` | `checksum_mismatch` | The book does not match the venue's checksum. |
| `reason` | `crossed` | The best bid is at or above the best ask. |
| `reason` | `empty_side` | The book has no bids or no asks. |
| `reason` | `invalid_level` | An update would take a level's size below zero. |
| `reason` | `missing_sequence` | A message came without its sequence number. |
| `reason` | `sequence_restarted` | The venue's sequence numbers went backwards. |
| `reason` | `epoch_changed` | The venue started a new version of the book. |
| `reason` | `out_of_range` | The price moved past every level the venue had sent. |
| `reason` | `snapshot_mismatch` | A later snapshot, or the chain, disagrees with the book. |
| `reason` | `bbo_mismatch` | The best bid or ask the venue reports is not the book's. |
| `reason` | `apply_failed` | An update, or a pool's state at startup, could not be applied. |
| `reason` | `block_abandoned` | The book included a proposed block that did not finalize. |
| `setting` | `connection` | The websocket URL, book depth, or channels changed. |
| `setting` | `market_limit` | The new list has more markets than one connection allows. |

- **`feed` is the recorder's connection to the venue,** not the Feed that
  maintains books for strategies. `book` is one market's order book.
- **A field that does not apply is left out.** `connection` appears only where a
  recorder replaces one of its connections alone, as Coinbase does for
  `exchange`. Connection events have a `symbol` only on Extended, where each
  market has its own connections. They have a `category`, such as `spot`,
  except on Coinbase, Extended, Hyperliquid and Lighter, which do not connect
  once per category.
- **Coinbase can start with an outage.** Its `exchange` connection keeps trying
  if it cannot open at startup. The first failure is logged as
  `market_data.feed.dropped`, so each outage still starts with one. Every
  other connection event follows a connection that was open.
- **Kalshi's gaps have no `symbol`.** It numbers a whole connection, so a gap
  costs every book on it. They are logged at most once a minute; `unreported`
  counts the others since the last one. A restart of its numbering, logged as
  `market_data.book.lost`, has no `symbol` either.
- **On-chain books are repaired from the chain.** Crystal, Pendle and the
  Uniswap and Slipstream pools log `market_data.book.lost` when a check finds
  that a book differs from the chain's, and replace it at once. After
  `apply_failed`, a pool is not recorded until the next check repairs it. KURU2
  cannot repair a book this way, so it keeps the book and logs
  `market_data.book.unrepaired`.
- **The proposed channel keeps its own books.** When they are wrong, it
  [resyncs](../../reference/market-data-spec/onchain-engine.md) them all and logs one
  `market_data.book.lost` with the `channel` `proposed` and no `symbol`. An
  update that cannot be applied to a pool can be logged twice: for its proposed
  block, then for its finalized one.
- **Market and restart events** come from every recorder that
  [hot-reloads](#config-refresh).
- **Not every venue logs every event yet.** Connection events come from the
  recorders that [reconnect in process](#reconnects). Extended replaces
  its connections after a gap, so it logs `market_data.feed.dropped` instead.
  QFEX still logs lost messages as plain text, as they may not be book updates.
- **Every exit on an error logs `market_data.recorder.failed` last,** such as
  after `attempt_limit` reconnects in a row, or any lost connection on a recorder
  that does not reconnect. A shutdown signal or `RUN_SECONDS` does not log it. A
  panic or a `SIGKILL`, as when memory runs out, cannot, so have the supervisor
  watch the process too.

## Supervision Checklist

For each live-only venue:

1. List exact native venue IDs in `production-services.json` (no checked-in
   market configs).
2. Deploy the recorder unit with `MARKET_DATA_ROOT`, `AVRO_CODEC`,
   `SEGMENT_SECONDS=900`, `MARKET_DATA_SEGMENT_SPOOL`,
   `MARKET_DATA_RECORDED_INSTRUMENTS`, and any venue overrides.
3. Capture stdout/stderr in durable logs (journald).
4. Restart on crashes only and monitor restarts as data-gap events.
5. Run one recorder per venue tree (or per category).
6. Alert if no segment grows recently for an expected market, or if an active
   `STARTNS.avro` file is older than the current UTC day without an open writer.

For on-chain venues ([on-chain recording engine](../../reference/market-data-spec/onchain-engine.md)):
- **Live follow:** omit `END_BLOCK` (tracks finalized blocks via
  `monadNewHeads` websocket with HTTP fallback).
- **Bounded backfill:** set both `START_BLOCK` and `END_BLOCK` (inclusive,
  finalized); exits once closed windows are written (`END_BLOCK` alone is
  rejected).

## Replay Readiness

Before relying on a live-only recording for research or replay:

- Confirm every expected market has at least one finalized segment.
- Confirm any active `STARTNS.avro` files are currently being written.
- Optionally audit with `finalize_market_data_files --dry-run --unfinalized-only`
  (should report zero recoveries).
- Confirm strategy/replay configs use the canonical instrument IDs written in
  each segment's `market_definition` header.
