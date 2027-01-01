# Config Schema

Monte's Rust programs each read a JSON config that says what to run. This page
lists every field in those files, for when you are reading a generated config,
fixing one that was rejected, or writing one by hand.

You rarely write most of this JSON yourself. The Python classes in `src/monte/`
generate it, and Rust checks it again when it loads. Only `runtime.json` is
normally written by hand.

| You want to | Program | Config | Usually written by |
| --- | --- | --- | --- |
| Say what a Strategy trades and how | All that run a Strategy | [Strategy config](#strategy-config), `strategy.json` | Python `Strategy` |
| Trade live, or rehearse it | `monte_bot` | [Runtime config](#runtime-config), `runtime.json`, plus a strategy config | You |
| Write Signal values to a table | `signal_sampling` | [Signal sampling config](#signal-sampling-config) | Python `SignalSamplingSpec` |
| Test a Strategy on recorded data | `strategy_simulation` | [Simulation config](#simulation-config), `simulation.json`, plus a strategy config | Python `StrategySimulation` |

The strategy config is always its own file, so the same one runs in simulation
and live. New to trading terms such as `bps`, `IOC`, `maker` or `drawdown`? See
the [Quant Jargon Cheat Sheet](../trading-primer.md#7-quant-jargon-cheat-sheet).

## Contents

- [How Objects Refer To Each Other](#how-objects-refer-to-each-other)
- [Unknown Keys](#unknown-keys)
- [Strategy Config](#strategy-config)
- [Runtime Config](#runtime-config)
  - [Feed overrides](#feed-overrides)
  - [Venue fields](#venue-fields)
  - [Signing keys](#signing-keys)
- [Signal Sampling Config](#signal-sampling-config)
- [Simulation Config](#simulation-config)
  - [Fields](#fields)
  - [Order rules from the recording](#order-rules-from-the-recording)
  - [Gas](#gas)
  - [Order quota](#order-quota)
  - [Simulator settings](#simulator-settings)
  - [Simulator Timing](#simulator-timing)
  - [Outputs](#outputs)
- [Where The Schema Lives In Code](#where-the-schema-lives-in-code)

## How Objects Refer To Each Other

Signals, Actors, samplers and lookaheads are JSON objects with an `id` and a
`type`. One object uses another by naming its `id`. Here a weighted average
reads two other Signals:

```json
{
  "id": "LinearCombination:...",
  "type": "LinearCombination",
  "weights": [0.8, 0.2],
  "signals": ["PriceForNotional:...", "Midpoint:..."]
}
```

- `type` says which kind of object to build.
- `id` is `<type>:<hash>`. Python derives the hash from the object's
  parameters, so the same Signal always gets the same ID.
- Every Signal named this way must be defined in the config's top-level
  `signals` list, or the config is rejected.

See [Object Configuration](../architecture/object-configuration.md) for more.

## Unknown Keys

A misspelled key is usually an error, so a typo can't silently turn off a limit.
There is one important exception:

| Config | A key it doesn't know |
| --- | --- |
| Strategy, including each Actor, `feed_settings` and `pnl_monitor_params` | Rejected |
| Runtime, including `feed_overrides` and each venue | Rejected |
| Simulation, including each simulator and `output` | Rejected |
| Signal sampling, at the top level | **Ignored** |
| Parameters of a Signal, sampler or lookahead; `post_trade` | Not always rejected |

Generate signal sampling configs from Python, which refuses an argument it
doesn't know.

## Strategy Config

A strategy config says what a Strategy trades, how it prices, and when it must
stop. [Strategy Config](../concepts/strategies/config.md) explains each key with
examples; this section is the short lookup.

Only `pnl_monitor_params` must be present.

| Field | Type | Meaning |
| --- | --- | --- |
| `actors` | List of Actors | The [Actors](../concepts/actors/README.md) that decide which orders to send. Each has a `type` (`Quoter` or `Aggressor`), an `instrument`, a `valuation` (the Signal it prices from) and its own parameters. |
| `signals` | List of Signals | Every Signal the Strategy uses, including those other Signals depend on. See the [Signal Library](../signals/README.md) for their parameters. |
| `feeds` | List of `{"instrument"}` | The instruments whose market data the Strategy reads. Python works these out from the Actors and Signals. |
| `pnl_monitor_params` | Object, **required** | The losses at which the Strategy reduces its position or stops. See [below](#pnl-limits). |
| `pnl_mark_signal` | Signal ID, or map of instrument to Signal ID | The price used to value positions for PnL, and fills for markouts. Default: each traded instrument's own `Microprice` with `exclude_own_orders: true`, which needs that instrument's feed and book ([details](../concepts/strategies/README.md#default-pnl-mark)). Formerly `pnl_valuation`, still accepted. |
| `order_reference_price` | Signal ID, or map of instrument to Signal ID | The price that order prices are checked against. Default: the instrument's own book, without the Strategy's own orders. See [Order reference price](../concepts/strategies/config.md#order-reference-price). |
| `max_order_price_deviation_bps` | Map of instrument to bps | Price collar: blocks an order priced further than this from the order reference price, or when there is no valid reference. A blocked modify becomes a cancel. Default: no collar. |
| `max_short_position` | Number, in base units | How far below zero any one instrument's position may go, counting sells that could still fill. Default: no limit. See [Short limit](../concepts/strategies/README.md#short-limit). |
| `global_position_projectors` | List of projectors | How to combine positions in several instruments into one, so Actors can limit the total. See [Global Position](../concepts/actors/global-position.md). |
| `feed_settings` | Map of instrument to settings | How each instrument's market data is handled. See [below](#feed-settings). |
| `trading_hours` | `{"time_zone", "start", "end", "days"}` | The daily window in which the Strategy may place orders; `days` is optional. Default: any time. See [Trading hours](../concepts/strategies/config.md#trading-hours). |

A starting position isn't part of the strategy config. Live, it is
[read from the account](../operations/live-strategies.md#position-at-startup). A
simulation sets `starting_positions` in its own config. Older files may still
have `starting_position` or `starting_positions`: a value of `0` loads with a
warning to delete it, and any other value is rejected.

### PnL limits

`pnl_monitor_params` stops a Strategy that is losing money. **Drawdown** is how far
PnL has fallen from its highest point.

| Field | Required | Meaning |
| --- | --- | --- |
| `drawdown_reduce` | yes | Drawdown, in the quote currency, at which the Strategy may only reduce its position (`ReducePosition` mode). `0` turns this check off. |
| `drawdown_shutdown` | yes | Drawdown, in the quote currency, at which it stops trading (`Stopped` mode). Can't be less than `drawdown_reduce`. `0` turns this check off. |
| `pnl_mark_resume_delay_seconds` | no | How long the PnL mark must stay valid before a paused Strategy resumes. Default `10`. Formerly `pnl_valuation_resume_delay_seconds`, still accepted. |

### Feed settings

`feed_settings` maps instruments to the fields below. Each instrument must be one
of the Strategy's feeds.
[Feed settings](../concepts/strategies/config.md#feed-settings) says when to
change each one.

| Field | Default | Meaning |
| --- | --- | --- |
| `max_book_depth_bps` | `200` | How far from the midpoint to keep book levels, on venues whose books are trimmed. `0` keeps every level. A Signal that reads deeper is rejected. |
| `caps_book_depth` | Per venue | Whether the book is trimmed at all. |
| `seeding_mode` | `"default"` | When a new feed's book is complete enough to use: `"default"` (the venue's rule), `"immediate"` (the first book update or snapshot with levels in it) or `"wait_for_snapshot"` (only a snapshot with levels in it). |
| `trades_lead_the_book` | Per venue | Whether a trade reduces the book before the venue's own book update arrives. |
| `requires_book` | `true` | Whether the whole Strategy waits while this book is not ready or is crossed (best bid above best ask). |
| `max_feed_silence_seconds` | `30` off-chain, `90` on-chain | How long the feed may go without an update before the Strategy cancels every order and waits for it, live and in simulation. Must be positive and at most `86400`. See [Silent Feeds](../architecture/feed-validity.md#silent-feeds). |
| `archive_source` | Per instrument | Replay only: `"native"` for the venue's own recording, `"external"` for a feed you recorded yourself. |
| `archive_channel` | None | Replay only: which channel of an external recording to read. Implies `"external"`. |

## Runtime Config

`runtime.json` says how a live Strategy connects: which venue accounts it trades
and where its market data comes from. `monte_bot` takes it with `--config`, and
the strategy config with `--strategy`. It must not contain `strategy` or
`strategy_path`.

A minimal file for one venue:

```json
{
  "strategy_id": "Strategy:btc_example",
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDTP",
    "symbol": "BTCUSDT",
    "tick_size": 0.1,
    "leverage": 5
  }
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `strategy_id` | yes | A name for this Strategy, in the form `StrategyName:identifier`. |
| `venue` | one of `venue`, `venues` | The one venue to trade. See [Venue fields](#venue-fields). |
| `venues` | one of `venue`, `venues` | A list of venues, one per instrument the Actors trade. Errors name each as `venues[i]`. See [Several Venues](../operations/live-strategies.md#several-venues). |
| `onchain_blocks` | no | Which blocks on-chain feeds follow: `"finalized"` (the default), which can't be undone, or `"proposed"`, about 0.55 s sooner but occasionally replaced. See [Proposed Channel](market-data-spec/onchain-engine.md#proposed-channel). |
| `feed_overrides` | no | Map of instrument to live-only feed settings. See [Feed overrides](#feed-overrides). |
| `max_feed_silence_seconds` | no | Deprecated. Map of instrument to seconds that replaces the strategy config's limit in this live run. Set it in the Strategy's [`feed_settings`](#feed-settings), or in `feed_overrides` for a live-only change. An instrument can't be both here and in `feed_overrides`. See [Silent Feeds](../architecture/feed-validity.md#silent-feeds). |
| `post_trade` | no | `async_queue_capacity`, the size of the queue for order and fill records waiting to be written. Output paths aren't set here: `monte_bot` writes to `--output-dir` ([Output Files](../operations/live-strategies.md#output-files)). |

### Feed overrides

Most Strategies need none of these. Use them when one live deployment should
read a different data stream, or give up on late data sooner. For a setting that
simulation should share, use [`feed_settings`](#feed-settings) in the strategy
config.

Recorders publish market data over NATS, a messaging system. Each message goes
to a named **subject**, such as `md.binance.btcusdtp.default`: venue, symbol,
then **channel**. `channel` and `subject` choose what the Strategy subscribes to.

Each key is an instrument, which must be one of the Strategy's feeds:

| Field | Default | Meaning |
| --- | --- | --- |
| `channel` | `default`, or `proposed` with `onchain_blocks` | Replaces the last part of the subject, such as `"bbo"`. Lowercase letters, digits and `_`, not starting or ending with `_`. |
| `subject` | Built from the instrument | Replaces the whole subject. No spaces or wildcards. Can't be combined with `channel`. |
| `direct_socket` | Read through NATS | Absolute path of a recorder's socket on this host, to read the feed straight from that recorder. Not supported by `--shadow-live`. See [Reading a Recorder Directly](../operations/live-strategies.md#reading-a-recorder-directly). |
| `stale_age_seconds` | `30` | How old arriving data may be before the feed is marked stale. |
| `max_feed_silence_seconds` | The strategy config's value, else see below | How long the feed may send nothing before it is marked stale. Takes precedence over [`feed_settings`](#feed-settings). |
| `seeding_mode`, `trades_lead_the_book`, `caps_book_depth` | The strategy config's value | As in [`feed_settings`](#feed-settings), and takes precedence over it. `"seeding_mode": "default"` goes back to the venue's rule. |

The two time limits catch different failures: `stale_age_seconds` catches data
that arrives late, and `max_feed_silence_seconds` catches data that stops. Both
must be positive and at most `86400`.

- **Recovery:** a stale feed recovers once data arrives younger than 2 s, or
  half of `stale_age_seconds` if that is less.
- **Default silence limit:** when `max_feed_silence_seconds` is set neither
  here nor in the strategy config, setting `stale_age_seconds` changes the silence limit too: to the same value, or 60 s
  more than it on an on-chain feed.

This example uses all three common patterns:

```json
"feed_overrides": {
  "BINANCE.BTCUSDTP": {
    "channel": "bbo",
    "seeding_mode": "immediate",
    "trades_lead_the_book": false,
    "caps_book_depth": false,
    "stale_age_seconds": 2.0
  },
  "BINANCE.BTCUSDT": {
    "subject": "custom.gateway.btcusdt.bbo",
    "seeding_mode": "immediate",
    "stale_age_seconds": 1.0
  },
  "OKX.BTCUSDTP": {
    "stale_age_seconds": 1.0,
    "max_feed_silence_seconds": 10.0
  }
}
```

- **`BINANCE.BTCUSDTP` reads another channel**, `md.binance.btcusdtp.bbo`, that
  you publish yourself. It carries only the best bid and offer (BBO), so the
  first message is a complete book.
- **`BINANCE.BTCUSDT` reads a subject of your own**, and is stale after 1 s of
  late data or silence.
- **`OKX.BTCUSDTP` separates the two limits:** data may be at most 1 s late, but
  the feed may be quiet for 10 s.

You don't need a `bbo` channel to get Binance's fastest quotes: Monte's recorder
already merges them into `default` ([Binance](../venues/market-data/binance.md)).

**Late packets are dropped.** On an off-chain feed that already has a book,
`monte_bot` ignores a full-book replacement older than data it has already seen
from the same publisher session, so a late quote can't overwrite a newer one. It
logs a warning. Book changes, trades and the recorder's own minute snapshots are
never dropped this way.

See
[Per-Feed Overrides And Custom Feeds](../operations/live-strategies.md#per-feed-overrides-and-custom-feeds)
for subject rules and how to check a config before trading.

### Venue fields

Every venue takes these fields:

| Field | Meaning |
| --- | --- |
| `type` | Which venue, from the table below. |
| `instrument` | The [instrument ID](instruments.md) to trade, such as `BINANCE.BTCUSDTP`. |
| `tick_size` | The price step that order prices are rounded to. |
| `target_base_quantity` | Spot and prediction markets only, and required there to trade live: the base balance the account holds when its position counts as zero. An account holding 2,500 MON with a target of 2,000 starts at +500. See [Position At Startup](../operations/live-strategies.md#position-at-startup). |
| `max_order_quantity`, `max_order_quote_notional` | Optional caps on one order's size, in base units, and value, in the quote currency. |

Each also needs fields that identify the market and account. The linked page
lists the optional ones, their defaults, and the credentials to set.

| `type` | Also required |
| --- | --- |
| [`AftermathPerps`](../venues/order-entry/aftermath-perps.md#configuration) | `grpc_url`, `market_id`, `account_id`, `capability_id` |
| [`Arcus`](../venues/order-entry/arcus.md#config-fields) | `market`, `account_address` |
| [`Atlas`](../venues/order-entry/atlas.md#config-fields) | `market_id`, `account` |
| [`Based`](../venues/order-entry/based.md#configuration) | `symbol`; `leverage` for a perpetual |
| [`Binance`](../venues/order-entry/binance.md#config-fields) | `symbol`; `leverage` for a perpetual |
| [`Bitget`](../venues/order-entry/bitget.md#config-fields) | `symbol`, `leverage` |
| [`Bybit`](../venues/order-entry/bybit.md#config-fields) | `category` (`"spot"` or `"linear"`), `symbol`; `leverage` for `"linear"` |
| [`Coinbase`](../venues/order-entry/coinbase.md#config-fields) | `product_id` |
| [`Crystal`](../venues/order-entry/crystal.md#config-fields) | `market_address`, `deposited_balances` |
| [`EdgeX`](../venues/order-entry/edgex.md#config-fields) | `contract_id`, `account_id` |
| [`Extended`](../venues/order-entry/extended.md#config-fields) | `market_name` |
| [`HelloTrade`](../venues/order-entry/hellotrade.md#config-fields) | `native_id`, `leverage` |
| [`Hyperliquid`](../venues/order-entry/hyperliquid.md#config-fields) | `native_id`; `leverage` for a perpetual |
| [`Kalshi`](../venues/order-entry/kalshi.md#config-fields) | `ticker`; `category: "perp"` for a perpetual |
| `Kraken` ([spot](../venues/order-entry/kraken.md#config-fields), [perpetuals](../venues/order-entry/kraken-futures.md#configuration)) | `native_id`, such as `BTC/USD` for spot or `PF_XBTUSD` for a perpetual |
| [`Kuru2`](../venues/order-entry/kuru2.md#config-fields) | `market_address`; `account_id` unless `order_entry` is `"direct"` |
| [`Lighter`](../venues/order-entry/lighter.md#config-fields) | `market_index`, `account_index`, and `api_key_index` or `api_keys` |
| [`Okx`](../venues/order-entry/okx.md#config-fields) | `native_id`; `leverage` for a perpetual |
| [`Ondo`](../venues/order-entry/ondo.md#config-fields) | `market`, `account_id` |
| [`Phoenix`](../venues/order-entry/phoenix.md#config-fields) | `rpc_url` |
| [`Polymarket`](../venues/order-entry/polymarket.md#config-fields) | `token_id` |
| [`Qfex`](../venues/order-entry/qfex.md#config-fields) | `symbol` |
| [`Travix`](../venues/order-entry/travix.md#config-fields) | `pair_name` |
| [`Univ3`](../venues/order-entry/univ3.md#config-fields) | `pool_address`, `executor_address` |
| [`Univ4`](../venues/order-entry/univ4.md#config-fields) | `currency0`, `currency1`, `fee`, `tick_spacing`, `executor_address` |

### Signing keys

Secrets never go in `runtime.json`. The config names the environment variable
that holds each one.

- **Venues that sign with a private key** read it from the variable named by
  `private_key_env`, by default `STRATEGY_PRIVATE_KEY`.
- **`Based`, `Binance`, `Bitget`, `Bybit`, `Kalshi`, `Okx`, `Ondo` and `Qfex`**
  use API credentials instead, each with its own variable names.

When a Strategy trades several venues, two may share a private key only if they
can't use the same nonce, the number that makes each signed request unique:

| Venues | May share a key with |
| --- | --- |
| `Crystal`, `Univ3`, `Univ4`, and `Kuru2` with `order_entry: "direct"` | One `Kuru2` using Relay. Not each other: all send transactions numbered by the key's one account nonce. |
| `Kuru2` using Relay, Kuru's hosted order service (the default) | One venue from the row above. Not another Relay venue. |
| `Phoenix` | Other `Phoenix` venues only |
| Every other venue that signs with a private key | Nothing |

## Signal Sampling Config

[Signal sampling](../core-workflow/signal-sampling.md) replays recorded data and
writes Signal values to a table, one row each time a **sampler** fires. This
config records Coinbase's MON-USD midpoint once a second, with the midpoint 2
seconds later beside it:

```json
{
  "feeds": [{ "instrument": "COINBASE.MONUSD" }],
  "signals": [
    { "id": "Midpoint:28a51140ae0ab274", "type": "Midpoint", "instrument": "COINBASE.MONUSD" }
  ],
  "output_signals": ["Midpoint:28a51140ae0ab274"],
  "samplers": [
    { "id": "ClockSampler:ed37529838005533", "type": "ClockSampler", "interval_ms": 1000 }
  ],
  "lookaheads": [
    {
      "id": "TimeLookahead:83017586e129e2e1",
      "type": "TimeLookahead",
      "signal": "Midpoint:28a51140ae0ab274",
      "seconds": 2
    }
  ],
  "start_ts": "2026-11-10T01:00:00Z",
  "end_ts": "2026-11-10T01:01:00Z"
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `feeds` | yes | The instruments to replay, at least one. Python works these out from the Signals, samplers and lookaheads. |
| `signals` | no | Definitions of every Signal the config uses. |
| `output_signals` | yes | IDs of the Signals to write as columns. |
| `samplers` | no | What makes the run write a row. See the table below. |
| `lookaheads` | no | Columns holding a Signal's value at a later time, used as fitting targets. See the table below. |
| `start_ts`, `end_ts` | yes | The time range to sample: an RFC 3339 string such as `"2026-11-10T01:00:00Z"`, or integer nanoseconds since the Unix epoch. |
| `init_ts` | no | When replay starts. Data from here to `start_ts` warms up the Signals but writes no rows. Default: 10 seconds before `start_ts`. |
| `feed_settings` | no | As in the [strategy config](#feed-settings). Use the same settings in both, so a Signal has the same values. `requires_book` and `max_feed_silence_seconds` have no effect here. |
| `output_path` | no | Where to write: a CSV file, or a directory for `npy`. Must be inside `SIGNAL_SAMPLING_ROOT`. The command line's `--output-path` replaces it, and may be anywhere. |
| `name` | no | Names the run, and picks a path under `SIGNAL_SAMPLING_ROOT` when there is no `output_path`. |
| `output_format` | no | `"csv"` (the default) or [`"npy"`](../core-workflow/signal-sampling.md#npy-output). The command line's `--format` replaces it. |

[Samplers](../core-workflow/signal-sampling.md#samplers) decide when to write a
row:

| `type` | Writes a row | Fields |
| --- | --- | --- |
| `BookSampler` | When an instrument's book changes | `instrument`, `bbo_price_only`, `bbo_quantity_only`, `intra_packet` |
| `TradeSampler` | When an instrument trades | `instrument`, `min_quantity`, `intra_packet` |
| `ClockSampler` | At a fixed interval | `interval_ms` |
| `EOPSignalSampler` | When a Signal reaches a threshold, or has moved by one, at the end of a packet | `input_signal`, `threshold` (a Signal ID), `mode` (`"absolute"` or `"relative"`) |
| `ImpulseSampler` | When a Signal emits a value | `input_signal` |
| `EndSampler` | Once, at `end_ts` | none |

[Lookaheads](../core-workflow/signal-sampling.md#lookaheads) record a Signal's
value later, once something has happened:

| `type` | Records the value after | Fields |
| --- | --- | --- |
| `TimeLookahead` | A number of seconds | `signal`, `seconds` |
| `TradeCountLookahead` | A number of trades | `signal`, `instrument`, `length` |
| `BBOPriceChangeLookahead` | A number of packets that change the best bid or offer price | `signal`, `instrument`, `length` |
| `BBOQuantityChangeLookahead` | A number of packets that change the best bid or offer's price or quantity | `signal`, `instrument`, `length` |
| `VolumeLookahead` | An amount of traded volume | `signal`, `instrument`, `volume` |
| `SignalLookahead` | One Signal has risen by the value of another | `observation_signal`, `clock_signal`, `threshold_signal` |

## Simulation Config

`simulation.json` says which recorded data to replay, how the simulated venue
behaves, and where to write results. The Python `StrategySimulation` and
`StrategySimulationBatch` classes write it, with one `strategy.json` per
Strategy.

This one runs a Strategy for a minute, assuming that each order and cancel takes
400 ms to show up in the market data:

```json
{
  "strategy_path": "strategy.json",
  "market_data_root": "tests/fixtures/market_data",
  "instruments": ["KURU2.MONUSDC", "COINBASE.MONUSD"],
  "start_ns": 1796396400000000000,
  "end_ns": 1796396460000000000,
  "default_tick_size": 0.000001,
  "tick_sizes": {
    "KURU2.MONUSDC": 0.000001
  },
  "simulator": {
    "instrument": "KURU2.MONUSDC",
    "latency_model": {
      "type": "constant_receive",
      "alo_submit_ms": 400,
      "non_alo_submit_ms": 400,
      "cancel_ms": 400,
      "fill_delta_vs_md_ms": 0
    }
  },
  "output": {
    "fills_csv": "fills.csv",
    "states_csv": "states.csv",
    "summary_json": "summary.json"
  }
}
```

Times ending in `_ns` are integer nanoseconds since the Unix epoch.
`strategy_path` is relative to the config file; `market_data_root` and the
output paths are relative to the directory you run the command from.

To compare several Strategies on the same data, use a **batch**: replace
`strategy_path` and `output` with a `strategy_cases` list. The two forms can't be
mixed.

### Fields

| Field | Required | Meaning |
| --- | --- | --- |
| `strategy_path` | yes, unless a batch | The strategy config file. A Strategy can't be written inline. |
| `strategy_cases` | yes for a batch | Cases, each with `strategy_path`, `output`, an optional `name` (default `strategy_<n>`), optional `starting_positions` that replace the ones below for that case, and optional `simulators` (covering the exact same instruments as the top-level `simulator`/`simulators`) that replace the simulator settings for that case. |
| `market_data_root` | yes | The directory holding recorded market data. |
| `instruments` | yes | The instruments to replay, at least one: those traded and those Signals read. |
| `start_ns` | yes | When trading starts. |
| `end_ns` | yes | When trading ends. Must be after `start_ns`. |
| `init_ns` | no | When replay starts, to warm up books and Signals before trading. Can't be after `start_ns`. Default: 10 seconds before it. |
| `simulator` | one of `simulator`, `simulators` | The simulated venue for one traded instrument. See [Simulator settings](#simulator-settings). |
| `simulators` | one of `simulator`, `simulators` | A list of them, one per traded instrument. |
| `output` | no | Which result files to write. See [Outputs](#outputs). |
| `starting_positions` | no | Map of instrument to position, in base units, that every case starts with, such as `{"KURU2.MONUSDC": -50000}`. Default: zero. |
| `default_tick_size` | yes | Positive fallback price step for simulated instruments with neither `tick_sizes` nor a recorded tick for the replay window (emits a warning). |
| `tick_sizes` | no | Map of instrument to price step. Must be a positive whole multiple of every recorded tick in `[start_ns, end_ns]`; when omitted, uses the recorded tick if available, else `default_tick_size` with a warning. See [Tick sizes](#tick-sizes). |
| `size_steps` | no | Map of instrument to quantity step. An Actor's orders that reduce a position are rounded to it. Default: [from the recording](#order-rules-from-the-recording). |
| `min_order_notionals` | no | Map of instrument to the smallest order value allowed (`price × quantity`), in the quote currency. Default: [from the recording](#order-rules-from-the-recording). |
| `fees_bps` | no | Map of instrument to fees in bps of the order's value, such as `{"KURU2.MONUSDC": {"maker": 0, "taker": 1}}`. `maker` applies when a resting order fills, `taker` when an order trades at once, and a negative fee is a rebate paid to you. Default: the venue's lowest-volume tier, in `crates/venues/src/fees.rs`, or for a Hyperliquid builder dex's perp, [what its recording says](../venues/market-data/hyperliquid.md#simulation). Leaving out one side keeps its default. An instrument with no default must give both, except `PENDLELOB`, which can give only `taker_per_year`: the market's annual taker fee, from 0 to 500 bps, the most Pendle sets. The simulator scales it by the time left (see [Pendle LOB](../venues/market-data/pendle-lob.md#simulation)). Each other fee must be under 100 bps, and name a simulated instrument. |
| `gas` | no | Map of `KURU2`, `CRYSTAL`, `UNIV3`, `UNIV4`, `PENDLE` or `PENDLELOB` instrument to transaction costs. See [Gas](#gas). Default: none. |
| `order_quota` | no | Map of venue to what it charges for orders beyond the quota that trading earns. See [Order quota](#order-quota). Default: none. |
| `include_funding` | no | Apply [funding](../operations/data-backfill/README.md#perpetual-funding), the periodic payments between long and short holders of a perpetual, and add `funding_quote` to the summary. Fails for a perpetual without funding support. Default `false`. |
| `funding_root` | no | Where the funding history is. Default: `MONTE_FUNDING_ROOT`, or else the `univ` directory beside `market_data_root`. |
| `include_yield` | no | Apply [Pendle interest and maturity](../venues/market-data/pendle.md#yield-and-maturity), and add `yield_quote` to the summary. Fails when the `pyIndex` history is missing. Default `false`. |
| `yield_fee_rate` | no | The share of `YT` (Yield Token) interest Pendle keeps, from 0 to below 1. Default `0.05`. |
| `maker_rewards` | no | Map of `PENDLELOB` instrument, one per market, to what Pendle pays its makers: `long_per_day` and `short_per_day` in quote (default 0), and `long_range` and `short_range` (default `0.035` and `0.07`). Adds `maker_rewards_quote` to the summary. Fails when the market's `PENDLE` pool was not recorded. See [Maker rewards](../venues/market-data/pendle-lob.md#maker-rewards). Default: none. |
| `holder_rewards` | no | Map of Pendle `PT` or `YT` to the [rewards paid for holding it](../venues/market-data/pendle.md#rewards-for-holding-pt-or-yt), such as `{"PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8": [{"apr": 0.04}]}`. Each has an `apr` from 0 to 1 (`0.04` is 4% a year) and optional `start_ns` and `end_ns`. Adds `holder_rewards_quote` to the summary. Default: none. |
| `include_markouts` | no | Add **markouts** to the summary: how far the price moved after each fill, a measure of fill quality. They use each traded instrument's PnL mark (`pnl_mark_signal` or its default), at `0`, `1`, `2`, `4`, `8`, `16`, `32`, `64`, `128` and `256` seconds after the fill is received. Default `false`. |
| `pnl_period_s` | no | Add `pnl_periods` to the summary: how much PnL changed in each period of this many seconds, to assess its [statistical significance](../core-workflow/build-a-strategy.md#statistical-significance-of-pnl). The run must have at least two whole periods. Default: none. |
| `ignore_drawdown_limits` | no | Turn `drawdown_reduce` and `drawdown_shutdown` off in every case, to [compare Strategies over the whole replay](../core-workflow/build-a-strategy.md#compare-strategies-without-drawdown-limits). The strategy files keep them, and the summary still reports `max_drawdown`. Default `false`. |

`include_funding` and `include_yield` also cover instruments that only have a
nonzero starting position.

### Order rules from the recording

A venue rejects orders that are too small or not a whole number of quantity
steps. Most recordings store those rules, so the simulator applies the same ones
as live trading without any config.

- **Quantity step:** `size_steps`, or else the recording.
- **Minimum order value:** `min_order_notionals`, or else the recording. Where
  recordings do not hold it, it is live trading's own minimum: 10 USDC on
  Hyperliquid main-dex perpetuals and 1 USDC on its outcome markets, 5 USDC on
  HelloTrade, and 1 USD on Aftermath. On Crystal, either value applies only to
  resting orders: IOC orders can be worth less, as in live trading.
- **Minimum quantity:** always the recording.

A rule that is in neither isn't applied. Older recordings may lack some.
[`size_rules.rs`](../../crates/market_data/src/replay/size_rules.rs) shows which
recorded field each venue uses.

### Tick sizes

For each simulated instrument, the simulator checks segments overlapping
`[start_ns, end_ns]` for a recorded tick size (falling back to
`legacy-market.json` when a segment predates `market_definition` headers).
Signal-only instruments are not checked. If the recorded tick changes inside
the replay window, `tick_sizes` must be set to a common multiple.

Only the archive being replayed is checked. `external` archives
(`archive_source: "external"`) and [Tardis](../venues/market-data/tardis.md)
archives record no tick, so they use `tick_sizes`, or `default_tick_size` with
a warning. If only part of the window has a recorded tick, because older
segments lack one or Tardis fallback fills a gap, that tick is used for the
whole window with a warning. Set `tick_sizes` if the venue changed its tick
in between.

Recorded ticks are read from:

- `tick_size`: Arcus, ATLAS, Aster (read from its definition, though unused for now because Aster cannot be simulated yet), Based, Binance, Bitget, Bullet, Bybit, Crypto.com, EdgeX, Gate, Kraken, KuCoin, OKX, Ondo
- `price_tick`: Extended, Phoenix, QFEX, Travix
- `quote_increment`: Coinbase
- `10^-price_decimals`: Lighter
- `10^-price_precision`: HelloTrade
- `tick_size / price_precision`: KURU2
- `tick_size / 10^price_decimals`: Aftermath Perps

Venues without a single fixed recorded tick here fall back to
`default_tick_size` with a warning when `tick_sizes` is unset: Hyperliquid and
Upbit (price-level-dependent grid), Polymarket (tick can change mid-recording),
Kalshi (multiple price-range steps), and Uniswap, `PENDLE` and other AMMs,
`PENDLELOB`, Crystal, Kuru v1 (no fixed tick in recorded definitions).

### Gas

Gas is the fee paid to a blockchain to run a transaction. A simulation leaves it
out unless `gas` lists the instrument. Trading itself doesn't change: the summary
adds `gas_quote` and `pnl_after_gas` beside `pnl`.

For example, this charges a strategy on a Pendle market on Ethereum:

```json
"gas": {
  "PENDLELOB.1.PT_SUSDE_25FEB2027_643C3A": {"base_fee_gwei": 0.5, "native_price": 1537}
}
```

Each transaction costs its gas times `base_fee_gwei + priority_fee_gwei`, paid in
the chain's native token, such as ETH or MON (1 gwei is a billionth of it). What
counts as a transaction depends on the venue:

| Venue | Transactions |
| --- | --- |
| `KURU2` | Orders are grouped as in live trading with `direct` order entry. Through Relay, Kuru pays, so don't set `gas`. |
| `CRYSTAL` | Each order, modify and cancel is one. |
| `UNIV3`, `UNIV4` | Each order, modify and cancel is one. So is withdrawing each resting order once it has filled, as live trading does ([auto-burn](../venues/order-entry/univ3.md)). |
| `PENDLELOB` | Posting an order only signs an offer and costs nothing. Each IOC is one transaction, filled or not. All the cancels an instrument sends at once share one. A modify pays for its cancel. |
| `PENDLE` | Each IOC is one transaction, filled or not. |

| Field | Default | Meaning |
| --- | --- | --- |
| `base_fee_gwei` | `100` on Monad, required elsewhere | The network's price per unit of gas. |
| `priority_fee_gwei` | `0` | A tip on top of it. |
| `native_price` | None | A fixed price of the native token in the quote currency. `mon_price` is the same field. |
| `mark_instrument` | On KURU2 and Crystal, the instrument itself if its recorded base asset is MON | The instrument whose PnL mark at the end of the run prices the native token, instead of `native_price`. |
| `prices` | None | Prices that change during the run. See [Changing gas prices](#changing-gas-prices). |
| `packed_base`, `packed_per_op`, `ioc` | `420000`, `100000`, `600000` | KURU2 gas limits, as in the venue config's [`gas`](../venues/order-entry/kuru2.md#gas). |
| `place`, `replace`, `cancel`, `ioc` | Below | Crystal and Uniswap gas for each of these. Withdrawing a filled Uniswap order costs `cancel`. |
| `cancel`, `cancel_extra`, `ioc` | Below | Pendle gas: a transaction that cancels one order, each further order it cancels, and an IOC. `PENDLE` takes only `ioc`. |

Set only one of `mark_instrument`, `native_price` and a `native_price` in
`prices`. Uniswap and Pendle need one of them. On a Uniswap pool whose base is the
native token, such as `UNIV4.143.MONUSDC_500`, set `mark_instrument` to the pool itself.
Neither a PT nor a YT prices the native token. On Pendle, the quote currency is the market's `accountingAsset`: if that is ETH
and gas is paid in ETH, `native_price` is `1`.

**Crystal's and Uniswap's defaults** are the limits live trading sends on Monad, which
charges the gas limit ([Crystal](../venues/order-entry/crystal.md#gas),
[Uniswap](../venues/order-entry/univ3.md#gas)). If your venue config changes them, set the
same values here. Other chains charge the gas used, so Uniswap's defaults there are
close to what simulated calls used on Ethereum, Arbitrum and Base in late December 2026.
All were within 25% of these numbers, for small swaps that cross few ticks:

| Chain | `place` | `replace` | `cancel` | `ioc` |
| --- | --- | --- | --- | --- |
| Crystal (Monad) | `350000` | `350000` | `250000` | `900000` |
| Uniswap on Monad | `650000` | `650000` | `400000` | `600000` |
| Uniswap elsewhere | `270000` | `290000` | `120000` | `120000` |

**Pendle's defaults** come from transactions of late December 2026. Monad charges the gas
limit, not the gas used, so its numbers include the margin senders usually leave:

| Chain | `cancel` | `cancel_extra` | `ioc` on `PENDLELOB` | `ioc` on `PENDLE` |
| --- | --- | --- | --- | --- |
| Monad | `122000` | `50000` | `1500000` | `900000` |
| Others | `65000` | `32000` | `570000` | `350000` |

- **A swap's gas varies.** Depending on the token and the side, the medians were up to about
  50% above or 25% below these. An IOC on `PENDLELOB` is assumed to take one maker's order;
  each further one adds about 140,000, or 500,000 on Monad.
- **Few samples.** Some medians come from fewer than 10 transactions, and only Monad,
  Ethereum and Arbitrum were measured. Set your own numbers where gas decides the result.
- **Aggregators cost more.** Paying with another token through one takes 0.7 to
  1.4 million gas.
- **Data fees are left out.** Base and some other layer 2 chains also charge for the
  data a transaction posts to Ethereum.

#### Changing gas prices

On Ethereum, the price of gas moves a lot within a day: on 24 December 2026, its hourly median
went from 0.07 to 0.50 gwei. List `prices` to charge each transaction the price at the
time it is sent:

```json
"prices": [
  {"start_ns": 1798070400000000000, "base_fee_gwei": 0.098, "native_price": 1524},
  {"start_ns": 1798074000000000000, "base_fee_gwei": 0.070, "native_price": 1523}
]
```

- Each entry applies until the next one. The first must start at or before the run's
  `start_ns`.
- `prices` replaces `base_fee_gwei`. `priority_fee_gwei` is still added.
- `native_price` is optional, but give it in every entry or in none. Without it, the
  total is converted at `native_price` or `mark_instrument`.

`scripts/simulation/gas_prices.py` builds the list from the chain's blocks and
DefiLlama's token prices:

```sh
python3 scripts/simulation/gas_prices.py --chain-id 1 \
  --start 2026-12-24T00:00Z --end 2026-12-25T00:00Z > gas_prices.json
```

### Order quota

Some venues let you send only as many orders as your trading earns, and sell you
more. A strategy that reprices often can spend more on orders than it makes.
Set `order_quota` to see what that would cost. For example, on Lighter
trading earns 1 quota per 2 USDC by default, and 1 per USDC on DOGE:

```json
"order_quota": {
  "LIGHTER": {
    "earned_per_quote": 0.5,
    "earned_per_quote_by_instrument": {"LIGHTER.DOGEUSDCP": 1},
    "price_quote": 0.0005,
    "free_every_s": 15
  }
}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `earned_per_quote` | required | Quota earned per unit of quote currency traded, as maker or taker. |
| `earned_per_quote_by_instrument` | None | Map of instrument to the rate it earns at instead of `earned_per_quote`. Each must be a simulated instrument of the venue. |
| `price_quote` | required | The price of one more unit of quota, in the quote currency. |
| `starting` | `0` | The quota held when the run starts. Leave it at 0 to see what the strategy costs once the starting quota is gone. |
| `free_every_s` | None | One request in every this many seconds needs no quota. |
| `count_cancels` | `false` | Whether a cancel uses quota too. A new order or a modify always uses 1. |

- **One quota per venue:** all of a venue's instruments share it, even if they earn
  at different rates.
- **Bought as needed:** when none is left as a request reaches the venue, its quota
  is bought at once. Quota earned later doesn't pay for it.
- **On the venue's clock:** a fill earns quota when it happens at the venue, even if
  the Strategy hasn't heard of it yet.
- **No quota on Lighter Standard:** instruments with `account_type` `"standard"` cost
  nothing, so a batch can compare account types.
- **Cost only:** it never refuses or delays an order.

Each venue's rates are on its page: [Lighter](../venues/order-entry/lighter.md)
and [Hyperliquid](../venues/order-entry/hyperliquid.md).

### Simulator settings

Each simulator stands in for the venue of one instrument:

| Field | Default | Meaning |
| --- | --- | --- |
| `instrument` | required | The instrument whose orders it fills. |
| `latency_model` | required | How long requests and responses take. See [Simulator Timing](#simulator-timing). |
| `level_queue_model` | `{"type": "power"}` | Level venues only. How much of a price level is assumed to be ahead of your order: see below. |
| `fill_on_book_cross` | `true` | Level venues only. Whether your resting order fills when the book shows the other side at or through its price, before any trade reaches it. See [Turning book cross fills off](../concepts/simulator-fill-model/level-venues.md#turning-book-cross-fills-off). |
| `account_type` | `"premium"` | Lighter only: `"premium"`, `"standard"` or `"plus"`. Sets the default fees, not the latency. |
| `order_entry_mode` | `"single_key"` | `"split_maker_taker"` simulates separate maker and taker keys, on Lighter Premium only. |

**Queue models.** Orders at one price fill in the order they arrived, so what
matters is how much quantity is ahead of yours. A **level venue** publishes only
the total at each price, so when that total shrinks, the simulator must guess
whether the quantity that left was ahead of your order or behind it.
`level_queue_model` sets how, as an object with a `type` and that model's own
parameters:

```json
"level_queue_model": {"type": "power", "cancel_ahead_exponent": 2}
```

- `"power"` takes a share of `(ahead / level) ^ cancel_ahead_exponent` from
  ahead. With half the level ahead of you and the default exponent of `2`, a
  quarter of each cancel is ahead. An exponent of `1` would make it half. It
  must be positive.
- `"risk_averse"` assumes cancels come from behind you first, so you fill later.
  It has no parameters.
- `"pendle_front"` is for `PENDLELOB` only. Your order joins ahead of the
  quantity its level shows, so no cancel is ahead of it. The other two join
  behind. Pendle publishes no rule for makers at one rate, so compare it with
  `"power"` to see how much the result depends on that place. The two runs are
  not strict bounds. It has no parameters.

[Level Venues](../concepts/simulator-fill-model/level-venues.md) explains all three.

**Not every venue can be simulated.** An instrument without a fill model is
rejected. [Simulator Fill Model](../concepts/simulator-fill-model/README.md#scope)
lists the supported venues.

### Simulator Timing

An order takes time to reach the venue, and the reply takes time to come back.
While a cancel is on its way, a trade can still fill the order.
`latency_model` sets those delays, in whole milliseconds unless noted:

```json
"latency_model": {
  "type": "constant_receive",
  "alo_submit_ms": 400,
  "non_alo_submit_ms": 400,
  "cancel_ms": 400
}
```

| Field | Models | Meaning |
| --- | --- | --- |
| `type` | all | `"constant_receive"`, `"constant_venue"` or `"recorded_venue"`, as below. |
| `alo_submit_ms` | both constant models | Delay for a new order with `post_only: true` (ALO, Add Liquidity Only). |
| `non_alo_submit_ms` | both constant models | Delay for any other new order, including an IOC (immediate-or-cancel). |
| `cancel_ms` | both constant models | Delay for a cancel. |
| `fill_delta_vs_md_ms` | `"constant_receive"` | Time from the market data that causes a fill to the Strategy learning of the fill. Default `0`. |
| `response_ms` | `"constant_venue"` | Time from the venue handling something to the Strategy receiving its response. |
| `alo_submit`, `non_alo_submit`, `cancel`, `response` | `"recorded_venue"` | Recorded delays, each a list of `[departure_ns, latency_ns]` samples in time order. |
| `fallback_alo_submit_ms`, `fallback_non_alo_submit_ms`, `fallback_cancel_ms`, `fallback_response_ms` | `"recorded_venue"` | Fixed delay for a list left out. Required for each one left out. |

In the constant models, every field but `fill_delta_vs_md_ms` is required, so
write `0` for no delay. In every model, include any delay the venue adds on
purpose (a speed bump); Monte doesn't add it. A modify takes the longer of the
new order's delay and the cancel delay.

The models differ in the clock the simulator matches orders on:

- **`"constant_receive"`** uses the time the recorder received each update. A
  delay runs from sending the request to the market data showing its effect. It
  works on every simulated venue, so start here.
- **`"constant_venue"`** uses the venue's own timestamps. A delay runs from
  sending the request to the venue stamping it. It needs a venue whose recordings
  have timestamps you can trust; see
  [Venue Time](../concepts/execution-and-simulator-semantics.md#venue-time).
- **`"recorded_venue"`** also uses the venue's own timestamps, but replays
  delays that vary over the run. Each list you give needs at least one sample
  between `start_ns` and `end_ns`. See
  [Recorded Latency](../concepts/execution-and-simulator-semantics.md#recorded-latency).

**A negative `fill_delta_vs_md_ms`** means your fill report arrives before the
public trade does. For `-50`, the simulator looks 50 ms ahead in the recording,
so every request delay must be at least 50.

See [Latency Parameters](../concepts/execution-and-simulator-semantics.md#latency-parameters)
for choosing values, and
[Moving Older Configs](../concepts/execution-and-simulator-semantics.md#moving-older-configs)
if a config is refused for an old latency setting.

### Outputs

The run always prints a JSON summary. It writes a file only when `output` gives
its path, and no two outputs may share one.

| Field | What it holds |
| --- | --- |
| `actions_csv` | Each request the Strategy sent: submits, cancels and modifies. |
| `responses_csv` | Each reply except fills: accepts, rejects, cancel results and expirations. A modify gets two: the old order's cancel, and the new order's accept or reject. Rejections have a `response_detail`. |
| `fills_csv` | Each fill, with the same columns as `responses_csv`. |
| `states_csv` | One row when the run is ready and one per strategy mode change, with PnL, high-water mark (peak PnL), drawdown and fair value. |
| `summary_json` | The summary, written once the run succeeds. For a batch, this case's part of it. Python always sets this. |

A batch prints its summaries in a `strategies` map, by case name. Each summary
has:

| Field | Meaning |
| --- | --- |
| `pnl` | Profit or loss, with any open position valued at its ending mark. |
| `closed_usd` | `pnl` without the value of open positions: the net cash from trading. |
| `max_drawdown` | The largest drawdown during the run. |
| `pnl_periods` | Only with `pnl_period_s`. The PnL `changes` in each whole period, in order, their standard deviation `std`, the PnL volatility over all of them `total_std`, and `t_stat`, their sum over `total_std`. |
| `ignore_drawdown_limits` | `true` when the run turned the drawdown limits off; otherwise left out. |
| `num_actions` | Requests sent, over all instruments. A modify counts once. |
| `funding_quote`, `yield_quote` | Only with `include_funding` or `include_yield`. |
| `maker_rewards_quote` | Only with `maker_rewards`. `pnl` itself doesn't include it. |
| `holder_rewards_quote` | Only with `holder_rewards`. `pnl` itself doesn't include it. |
| `gas_quote`, `pnl_after_gas` | Only with `gas`. `pnl` itself doesn't include gas. |
| `order_quota_quote`, `order_quota` | Only with `order_quota`. The cost of the orders beyond the quota earned, and per venue the requests that `used` quota or were `free`, and the quota `earned` and `bought`. `pnl` itself doesn't include it. |
| `instr_stats` | Results per traded instrument, as below. |

Each instrument in `instr_stats` has:

- **Position:** `ending_position`, `min_position`, `max_position` and
  `ending_mark_price`. Positions are never added across instruments, which can
  trade in different units.
- **Fills:** `num_fills`, and `volume` in base units, split into `pass_volume`
  (as maker) and `aggr_volume` (as taker). `fills_by_category` splits the same
  fills by how they came about, each with its `num_fills` and `volume`; see
  [Fill categories](../core-workflow/build-a-strategy.md#fill-categories). On a
  level venue,
  `num_book_cross_fills` and `book_cross_volume` are the part that came from
  [the book crossing an order](../concepts/simulator-fill-model/level-venues.md#turning-book-cross-fills-off)
  before any trade reached it. Where the book leads its trades, they are an
  upper bound on the fills no trade explains.
- **Requests:** `num_submit_attempts`, `num_submit_successes` and
  `num_submit_rejects`, and the same three for cancels. A modify counts as one
  submit attempt and one cancel attempt.
- **When asked for:** `gas` (`calls`, the number of transactions, `gas`,
  `gas_mon` or, off Monad, `gas_native`, and `gas_quote`), and
  `markouts` with the `pnl_mark_signal` they used. Only compare markouts that
  use the same mark.

## Where The Schema Lives In Code

If this page and the code disagree, the code is right:

| Config | Code |
| --- | --- |
| Strategy, runtime and signal sampling | [`crates/config/src/lib.rs`](../../crates/config/src/lib.rs) |
| Actors | [`crates/config/src/actor_config.rs`](../../crates/config/src/actor_config.rs) |
| Venues | [`crates/config/src/venues/`](../../crates/config/src/venues/mod.rs) |
| Checks across fields | [`crates/config/src/validation.rs`](../../crates/config/src/validation.rs) |
| Simulation | [`crates/runtime/src/strategy_simulation/spec.rs`](../../crates/runtime/src/strategy_simulation/spec.rs) |

## Related Docs

- [Object Configuration](../architecture/object-configuration.md)
- [Signal Sampling](../core-workflow/signal-sampling.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Strategies](../concepts/strategies/README.md)
- [Simulator Fill Model](../concepts/simulator-fill-model/README.md)
