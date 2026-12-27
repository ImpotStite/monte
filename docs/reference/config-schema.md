# Config Schema

- **Strict parsing everywhere:** every config struct rejects unknown JSON keys
  (`deny_unknown_fields`), so typos fail at load time.
- **Python generates, Rust validates:** prefer the Python helpers under
  `src/monte/` rather than hand-writing JSON; inspect emitted JSON for
  reproducibility.
- **`runtime.json` never embeds `strategy`:** live runs keep strategy logic
  and venue/runtime wiring in separate files so the same strategy JSON runs in
  simulation, shadow, and live.

Field-level map of the JSON configs (new to trading terms like `bps`, `IOC`,
`maker`/`taker`, or `drawdown`? See the
[Trading & Market-Making Primer](../trading-primer.md#7-quant-jargon-cheat-sheet)).
Source of truth:

- general runtime, Strategy, signal sampling, sampler, lookahead, and Signal config:
  [`crates/config/src/lib.rs`](../../crates/config/src/lib.rs)
- strategy simulation specs:
  [`crates/runtime/src/strategy_simulation/spec.rs`](../../crates/runtime/src/strategy_simulation/spec.rs)
- simulator timing:
  [`crates/simulator/src/config.rs`](../../crates/simulator/src/config.rs)

## Contents

- [Object Shape](#object-shape)
- [Strategy Config](#strategy-config)
- [Runtime Config](#runtime-config)
- [Signal Sampling Config](#signal-sampling-config)
- [Simulation Config](#simulation-config)
- [Validation Notes](#validation-notes)

## Object Shape

Most configured objects use this shape:

```json
{
  "id": "LinearCombination:...",
  "type": "LinearCombination",
  "weights": [0.8, 0.2],
  "signals": ["PriceForNotional:...", "Midpoint:..."]
}
```

- `type` chooses a Rust constructor.
- `id` is a deterministic reference used by other config objects.
- Nested Signal parameters serialize as Signal IDs; the top-level `signals`
  array holds the full definitions needed to build the graph.

## Strategy Config

`StrategyConfig` is the core strategy object, used by live trading and
strategy simulation.

| Field | Required | Meaning |
| --- | --- | --- |
| `actors` | no | Actor configs. Each Actor has `type`, usually `instrument`, usually `valuation`, and actor-specific parameters. |
| `signals` | no | Signal graph definitions for Actor valuations, the PnL mark and the order reference price, including their dependencies. |
| `feeds` | no | Feed subscriptions. Python `Strategy` normally infers these from Actors and Signals. |
| `feed_settings` | no | Instrument-to-settings map: per-instrument Engine book depth and feed policies (`max_book_depth_bps`, `seeding_mode`, `trades_lead_the_book`, `caps_book_depth`), applied uniformly across `signal_sampling`, `strategy_simulation`, and `monte_bot`. Also whether the strategy needs each feed's book (`requires_book`). See [Feed settings](../concepts/strategies/config.md#feed-settings). |
| `global_position_projectors` | no | Projectors that convert instrument positions into equivalent positions for actors, combining exposure across correlated or multi-venue instruments into one common unit so actors can skew and cap aggregate risk. |
| `max_short_position` | no | Optional per-instrument short limit (e.g. with a limit of `100` and a long position of `+50`, up to `150` of working and new sells is allowed because `150 - 50 = 100` net short exposure). When an instrument's working and new sell quantity, less its position, would exceed it, a blocked sell is dropped. For a blocked modify the strategy also requests cancellation of the stale sell. For a blocked single-level `submit_then_cancel` replacement it requests cancellation of every cancellable order for that Actor on the affected side, including any older quote left resting after a rejected cancel. The same cancellation rules apply to replacements blocked by the price collar or submit rejection policy. Working sells are every sell that could still fill: resting, cancel pending until confirmed, and unanswered IOCs. |
| `order_reference_price` | no | Signal ID for all traded instruments or a map from traded instrument to Signal ID. The [order reference price](../concepts/strategies/config.md#order-reference-price) applies to the price collar and maximum order notional. Unspecified instruments use their own book excluding own orders. An invalid configured reference blocks orders and triggers cancellation. |
| `max_order_price_deviation_bps` | no | Instrument-to-basis-points map. Blocks `SubmitLimit`, `SubmitIoc` and `ModifyLimit` outside the configured deviation from the order reference price or when no valid reference is available. A blocked `ModifyLimit` becomes a `Cancel`. |
| `pnl_mark_signal` | no | Signal ID or instrument-to-Signal-ID map used to mark inventory for PnL monitoring and fills for markouts. Defaults to each traded instrument's own `Microprice` with `exclude_own_orders: true`, which needs that instrument's feed and book ([details](../concepts/strategies/README.md#default-pnl-mark)). Formerly `pnl_valuation`, still accepted. |
| `pnl_monitor_params` | yes | Drawdown and pause/resume parameters. |
| `trading_hours` | no | `{"time_zone", "start", "end", "days"?}`: when the Strategy may place orders. IANA `time_zone`, `HH:MM` or `HH:MM:SS` local times; `days` from `Mon`..`Sun`, default every day. See [Trading hours](../concepts/strategies/config.md#trading-hours). |

Where a run starts is not part of the strategy config: live, it is read from
the account (see [Position At Startup](../operations/live-strategies.md#position-at-startup)),
and a simulation sets `starting_positions` in its spec. The removed
`starting_position` and `starting_positions` fields still load at `0`, with a
warning to delete them; any other value is rejected.

`feed_settings.<instrument>` takes only these fields (unknown fields are rejected; every instrument must be one of the strategy's feeds):

| Field | Meaning |
| --- | --- |
| `max_book_depth_bps` | Non-negative finite number of basis points from the midpoint kept on depth-capped level venues (`200` default; `0` keeps every level). |
| `archive_source` | Select `native` or `external` archives for replay. |
| `archive_channel` | Select an external archive channel. Implies `external` and cannot be combined with `native`. |
| `seeding_mode` | Override how the feed becomes valid: `default` (venue default), `immediate` (seed on the first book update or non-empty book snapshot), or `wait_for_snapshot` (require a non-empty book snapshot). |
| `trades_lead_the_book` | Boolean overriding `SourceExchange::trades_lead_the_book` for this instrument. |
| `caps_book_depth` | Boolean overriding `SourceExchange::caps_book_depth` (whether `max_book_depth_bps` trimming applies to this instrument). |
| `requires_book` | Boolean, default `true`: whether an unseeded or crossed book for this instrument holds back the whole strategy. See [`requires_book`](../concepts/strategies/config.md#requires_book). |

In live runs (`--live`, `--shadow-live`, `--live-sim`), `runtime.json` `feed_overrides.<instrument>` merges field-by-field on top of `strategy.json` `feed_settings.<instrument>`, which in turn overrides `SourceExchange` defaults.

`pnl_monitor_params` takes only these fields:

| Field | Meaning |
| --- | --- |
| `drawdown_reduce` | Positive quote-currency loss from peak PnL (high-water mark) where Strategy behavior should switch to reducing risk (`ReducePosition`). |
| `drawdown_shutdown` | Positive quote-currency loss from peak PnL (high-water mark) where Strategy behavior should stop trading (`Stopped`). |
| `pnl_mark_resume_delay_seconds` | Seconds that PnL mark must remain valid before a paused Strategy resumes. Defaults to `10`. Formerly `pnl_valuation_resume_delay_seconds`, still accepted. |

Each Actor `type` has its own config type in
`crates/config/src/actor_config.rs` (`QuoterConfig`, `AggressorConfig`). The
strategy config, each Actor, and `pnl_monitor_params` reject any key they do
not take, and any value of the wrong type, when the config loads; the error
names the key and the section, such as
``actors[0] (Quoter:q1): unknown field `postOnly` ``. See
[Actors](../concepts/actors/README.md); Signal fields are in
[Signal Library](../signals/README.md).

## Runtime Config

`RuntimeConfig` holds live or service runtime concerns such as venue and
post-trade settings. For `monte_bot`, the behavior-only `StrategyConfig` goes
in a separate strategy JSON file passed with `--strategy`; the strategy process injects it in
memory before schema validation and runner construction. Runtime JSON files
must not contain `strategy` or `strategy_path`.

| Field | Required | Meaning |
| --- | --- | --- |
| `strategy_id` | yes | Strategy identifier in `StrategyName:identifier` form. |
| `venue` | one of `venue`, `venues` | Venue config, tagged by `type`: `Kuru2`, `Crystal`, `AftermathPerps`, `HelloTrade`, `Hyperliquid`, `Kraken`, `Lighter`, `Atlas`, `Based`, `EdgeX`, `Extended`, `Okx`, `Binance`, `Bitget`, `Bybit`, `Coinbase`, `Phoenix`, `Polymarket`, `Ondo`, `Qfex`, `Kalshi`, `Travix`, `Univ3`, or `Univ4`. |
| `venues` | one of `venue`, `venues` | A list of venue configs, for a strategy trading several venues: one per instrument its actors trade. Errors name each as `venues[i]`. See [Several Venues](../operations/live-strategies.md#several-venues). |
| `onchain_blocks` | no | Which blocks on-chain feeds follow: `finalized` (the default) or `proposed`, on the live stream's proposed channel. See [Proposed Channel](market-data-spec/onchain-engine.md#proposed-channel). |
| `post_trade` | no | Post-trade writer settings: `async_queue_capacity`. Output paths are not config; `monte_bot` writes to `--output-dir` (see [Output Files](../operations/live-strategies.md#output-files)), and `jsonl_path`, `actions_csv_path`, and `responses_csv_path` are rejected. |
| `max_feed_silence_seconds` | no | Backwards-compatible instrument-to-seconds map: how long a feed may go without an envelope before the live runtime marks it stale, for feeds that should not use the default of 30 s (90 s for an on-chain feed). May instead be set per instrument inside `feed_overrides.<instrument>.max_feed_silence_seconds` (cannot be set in both places for the same instrument). Each instrument must be one of the strategy's feeds, and each limit finite positive (at most `86400`). See [Silent Feeds](../architecture/feed-validity.md#silent-feeds). |
| `feed_overrides` | no | Instrument-to-override map: per-feed live runtime overrides for NATS subject/channel routing, seeding policy, trade-impact behavior, book depth capping, arriving-data staleness limits, and silence timeouts. Policy fields merge field-by-field over `strategy.json` `feed_settings.<instrument>`. Each instrument must be one of the strategy's feeds. |

`feed_overrides.<instrument>` takes only these fields (unknown fields are rejected):

| Field | Meaning |
| --- | --- |
| `channel` | Override the channel token in `md.<venue>.<symbol>.<channel>` (for example `"bbo"`, `"proposed"`, or `"default"`). Must be a non-empty lowercase ASCII token matching `[a-z0-9_]` without leading or trailing `_`. Mutually exclusive with `subject`. |
| `subject` | Explicit full NATS subject override (non-empty dot-separated ASCII tokens without whitespace or wildcards). Mutually exclusive with `channel`. |
| `seeding_mode` | Override how the feed becomes valid (`default`, `immediate`, or `wait_for_snapshot`), taking precedence over `strategy.json` `feed_settings.<instrument>.seeding_mode`. Setting `"default"` explicitly reverts a strategy-level override to the venue default. |
| `trades_lead_the_book` | Boolean overriding `strategy.json` `feed_settings.<instrument>.trades_lead_the_book` and `SourceExchange::trades_lead_the_book`. |
| `caps_book_depth` | Boolean overriding `strategy.json` `feed_settings.<instrument>.caps_book_depth` and `SourceExchange::caps_book_depth`. |
| `stale_age_seconds` | Finite positive number of seconds (at most `86400`) overriding the live arriving-data staleness limit (`30` s by default). Recovery requires arriving data younger than `min(2 s, stale_age_seconds / 2)`. When neither `feed_overrides.<instrument>.max_feed_silence_seconds` nor top-level `max_feed_silence_seconds` sets this instrument, its silence timeout also derives from `stale_age_seconds` (`stale_age_seconds` off-chain, `60 s + stale_age_seconds` on-chain). |
| `max_feed_silence_seconds` | Finite positive number of seconds (at most `86400`) overriding how long this feed may go without an envelope before the live runtime marks it stale. Equivalent to top-level `max_feed_silence_seconds.<instrument>` and mutually exclusive with it for the same instrument; always takes precedence over `stale_age_seconds` silence derivation. |

Example `runtime.json` combining three common `feed_overrides` patterns:

```json
{
  "strategy_id": "Strategy:btc_example",
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDTP",
    "tick_size": 0.1,
    "symbol": "BTCUSDT",
    "leverage": 5
  },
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
}
```

- **Custom channel override (`BINANCE.BTCUSDTP`):** subscribes to an
  external publisher on `md.binance.btcusdtp.bbo`, seeds immediately on the
  first book update or non-empty book snapshot, disables trade-to-book
  adjustment and book-depth capping, and marks arriving data stale after `2.0` s
  (recovering under `1.0` s; silence timeout also derives to `2.0` s). Monte's
  native Binance recorder already arbitrates `@bookTicker` / Spot SBE
  `@bestBidAsk` onto the `.default` channel; see
  [Binance Market Data](../venues/market-data/binance.md).
- **External gateway on a custom subject (`BINANCE.BTCUSDT`):** subscribes
  directly to `custom.gateway.btcusdt.bbo`, seeds immediately, and tightens
  arriving-data staleness and derived silence limits to `1.0` s (recovering
  under `0.5` s).
- **Decoupled staleness and silence (`OKX.BTCUSDTP`):** enforces a `1.0` s
  arriving-data staleness limit (`stale_age_seconds`) while allowing up to
  `10.0` s between envelopes via `max_feed_silence_seconds` inside the same
  `feed_overrides` entry (existing configs using top-level
  `max_feed_silence_seconds` remain supported).

**Out-of-order off-chain packet guard:** within a publisher session on an
already-seeded off-chain feed, `monte_bot` drops non-empty, non-recorder
`BookSnapshot` packets (such as full-book/BBO replacement quotes) whose
timestamp is strictly older than the highest packet timestamp already seen in
that session before mutating the book (logging a power-of-two rate-limited
warning). Incremental book updates, trades, empty `BookSnapshot` unseed
markers, synthetic 1-minute recorder book images, snapshots on unseeded feeds,
and distinct updates sharing the latest timestamp remain preserved, and a new
`publisher_session_id` resets the session watermark. See
[Per-Feed Overrides And Custom Feeds](../operations/live-strategies.md#per-feed-overrides-and-custom-feeds)
for subject-resolution rules and validation commands.

Every venue type also takes `private_key_env`, the environment variable its
signing key is read from (default `STRATEGY_PRIVATE_KEY`), except `Okx`,
`Based`, `Binance`, `Bitget`, `Bybit`, `Ondo`, `Qfex`, and `Kalshi` (which defaults to `KALSHI_PRIVATE_KEY_PEM`),
which use API credentials instead of a wallet key. Venues may share a
key only where their nonces cannot collide: at most one venue per key sends
its own transactions (Crystal, `Kuru2` with `order_entry` `direct`),
at most one signs Kuru Relay intents (`Kuru2` through Relay), and an
AftermathPerps, HelloTrade, Hyperliquid, Kraken, Lighter, Atlas, EdgeX, Extended, Coinbase,
Polymarket, Ondo Perps, Phoenix, QFEX, Kalshi, or Travix venue shares its key with nothing.

`venue` fields by `type`:

- `Kuru2`: `instrument`, `tick_size`, `market_address`, optional `symbol`,
  `order_entry` (`relay`, the default, or `direct`), and the AccountCore
  `account_id`, required for `relay`; rejects unknown fields. With `direct`, also the gas
  its own transactions pay: `gas` (`packed_base`, `packed_per_op`, `ioc`
  limits) and `max_fee_per_gas_gwei` / `max_priority_fee_per_gas_gwei`; see
  [Gas](../venues/order-entry/kuru2.md#gas).
- `AftermathPerps`: `instrument`, `tick_size`, `grpc_url`, `market_id`,
  `account_id`, `capability_id`, optional `capability_role` (`"admin"` or
  `"assistant"`; omit to accept either wallet role), `ioc_order_type` (`"ioc"`,
  Immediate-or-Cancel — fill what you can immediately and cancel any remainder
  — or `"fok"`, Fill-Or-Kill — fill the entire order immediately or cancel all
  of it; `"market"` is refused, as it sends no limit price), `leverage`, `order_ttl_ms`, `max_gas_budget_mist`,
  `gas_price_mist`, `submit_enabled` (default `true`), `builder_code`
  (`integrator_id`, `integrator_fee_bps`), `feed_mode` (`"finalized"` or
  `"executed"`), `stream_url`, `stream_api_key_env`, `base_price_feed_id` /
  `collateral_price_feed_id` (auto-resolved via GraphQL if omitted),
  `call_package_override` + `package_version_override`, `private_key_env`
  (default `STRATEGY_PRIVATE_KEY`: Ed25519 or ML-DSA-65), `pq_private_key_env`
  (2-of-2 Hybrid multisig), and `sender_address` (Sui Address Alias); see
  [Aftermath Perps Order Entry](../venues/order-entry/aftermath-perps.md).
- `Crystal`, `HelloTrade`, `Hyperliquid`: see
  [Crystal](../venues/order-entry/crystal.md),
  [HelloTrade](../venues/order-entry/hellotrade.md), and
  [Hyperliquid](../venues/order-entry/hyperliquid.md) for their venue-specific
  fields.
- `Kraken` uses `instrument`, `tick_size`, `native_id`, and optional `api_key_env`
  (default `KRAKEN_API_KEY`) and `shutdown_grace_secs`. For [spot](../venues/order-entry/kraken.md),
  pair `KRAKEN.BTCUSD` with `BTC/USD` and set `target_base_quantity`. For
  [perpetuals](../venues/order-entry/kraken-futures.md), pair `KRAKEN.BTCUSDP`
  with `PF_XBTUSD` and omit `target_base_quantity`.
- `Lighter`: `instrument`, `tick_size`, `market_index`, `account_index`,
  `api_key_index`, and optionally `network` and `shutdown_grace_secs`; see
  [Lighter Live](../venues/order-entry/lighter.md).
- `Atlas`: `instrument`, `tick_size`, `market_id` (a perp's `marketId`),
  `account`, and optionally `nonce_channel` (0 to 3), `api_url`,
  `websocket_url` and `shutdown_grace_secs`; see
  [ATLAS Order Entry](../venues/order-entry/atlas.md).
- [EdgeX](../venues/order-entry/edgex.md) uses `type: "EdgeX"`, `instrument`, numeric `contract_id` and `account_id`, and `tick_size`. Override credential names with `api_key_env`, `api_secret_env`, `passphrase_env` and `private_key_env`.
- `Extended`: `instrument`, `market_name` (`BTC-USD` or `BTCSPOT-USD`),
  `tick_size`, `target_base_quantity` (spot live), optional `leverage` (integer
  >= 1; spot always 1x), `api_key_env` (default `EXTENDED_API_KEY`),
  `private_key_env` (default `STRATEGY_PRIVATE_KEY`), `network` (`mainnet` or
  `testnet`), and `shutdown_grace_secs`; see
  [Extended Order Entry](../venues/order-entry/extended.md).
- `Polymarket`: `instrument`, `token_id` (1–80 decimal digits), `tick_size`,
  `target_base_quantity` (required live), optional `network` (`mainnet` or
  `amoy`), `signature_type` (`eoa`, `proxy`, `gnosis_safe`, `poly1271`),
  `funder_address`, `builder_code`, `use_exchange_v3`, `enable_heartbeats`,
  `api_key_env`, `api_secret_env`, `api_passphrase_env`, `private_key_env`, and
  `shutdown_grace_secs`; see
  [Polymarket Order Entry](../venues/order-entry/polymarket.md).
- `Okx`: `instrument`, `native_id` (`BTC-USDT` or `BTC-USDT-SWAP`),
  `tick_size`, `leverage` (perps only) or `target_base_quantity` (spot only),
  and optionally `network` (`mainnet` or `testnet`), `api_key_env`,
  `api_secret_env`, `api_passphrase_env`, and `shutdown_grace_secs`; see
  [OKX Live](../venues/order-entry/okx.md).
- `Binance`: `instrument`, `tick_size`, `symbol`, optional `category` (`spot`
  or `perp`, inferred from `instrument` when omitted), `leverage` (perp only),
  `target_base_quantity` (spot only), and optionally `network`,
  `shutdown_grace_secs`, `api_key_env` (default `BINANCE_API_KEY`), and
  `api_secret_env` (default `BINANCE_API_SECRET`); see
  [Binance Live](../venues/order-entry/binance.md).
- `Bitget`: `instrument` (`BITGET.<SYMBOL>P`; USDT-settled perpetuals only), `symbol`
  (such as `ETHUSDT`), `tick_size`, and `leverage` (a whole number >= 1); for the optional
  fields see [Bitget Order Entry](../venues/order-entry/bitget.md#configuration).
- `Based`: `instrument`, `tick_size`, `symbol`, optional `category` (`spot`
  or `perp`, inferred from `instrument` when omitted; perpetuals are live on
  Based API), `leverage` (perp only), `target_base_quantity` (spot only), and
  optionally `network`, `shutdown_grace_secs`, `api_key_env` (default
  `BASED_API_KEY`), and `api_secret_env` (default `BASED_API_SECRET`); see
  [Based Order Entry](../venues/order-entry/based.md).
- `Bybit`: `instrument`, `tick_size`, `category` (`spot` or `linear`),
  `symbol`, `leverage` (required for `linear`), `target_base_quantity` (required
  for live `spot`), and optionally `network`, `api_key_env` (default
  `BYBIT_API_KEY`), `api_secret_env` (default `BYBIT_API_SECRET`), and
  `shutdown_grace_secs`; see [Bybit Order Entry](../venues/order-entry/bybit.md).
- `Coinbase`: `instrument`, `product_id`, `tick_size`, `target_base_quantity`,
  optional `api_key_name_env` (default `COINBASE_API_KEY_NAME`), and optionally
  `shutdown_grace_secs`; see
  [Coinbase Order Entry](../venues/order-entry/coinbase.md).
- `Ondo` requires `instrument`, `market`, `account_id` and `tick_size`. See [Ondo Perps Order Entry](../venues/order-entry/ondo.md) for API credentials and order caps.
- `Qfex`: `instrument`, `symbol` (native symbol such as `AAPL-USD`),
  `tick_size`, and optionally `rest_url`, `websocket_url`, `account_id`,
  `builder_code`, `dark` (default `false`), `cancel_on_disconnect` (default
  `true`), `api_key_env` (default `QFEX_API_KEY`), `api_secret_env` (default
  `QFEX_API_SECRET`), and `shutdown_grace_secs`; see
  [QFEX Order Entry](../venues/order-entry/qfex.md).
- `Phoenix`: `instrument` (`PHOENIX.<BASE>USDCP`), `tick_size`, `rpc_url`, and
  optionally `send_urls`, `asset_id`, `rest_url`, `websocket_url`,
  `program_id`, `trader_pda_index`, `subaccount_index` (must be `0`, cross-margin only), `compute_unit_limit`
  (default `400000`), `priority_fee_lamports`, `max_priority_fee_lamports`
  (default `100000`), `skip_preflight`,
  `commitment` (default `confirmed`), `maker_fee_bps`, `taker_fee_bps`,
  `keypair_path` (instead of `private_key_env`), and `shutdown_grace_secs`
  (default `20`); see [Phoenix Eternal Order Entry](../venues/order-entry/phoenix.md).
- `Kalshi`: `instrument` (`KALSHI.<TICKER>` or `KALSHI.PERP.<BASE><QUOTE>P`),
  `ticker`, `tick_size`, `target_base_quantity` (required for `event`,
  forbidden for `perp`), and optionally `category` (`event` default, or `perp`),
  `environment` (`prod` or `demo`), `subaccount` (`0`–`63`),
  `self_trade_prevention`, `cancel_order_on_pause` (default `true`), `rest_url`,
  `websocket_url`, `api_key_env` (default `KALSHI_API_KEY_ID`),
  `private_key_env` (default `KALSHI_PRIVATE_KEY_PEM`), and
  `shutdown_grace_secs`; see [Kalshi Order Entry](../venues/order-entry/kalshi.md).
- `Travix`: `instrument`, `pair_name` (contract pair symbol such as `MON-USDC`),
  `tick_size`, and optionally `network` (`mainnet` or `staging`), `rest_url`,
  `websocket_url`, `leverage`, `margin_type` (`1` isolated or `2` cross),
  `private_key_env` (default `STRATEGY_PRIVATE_KEY`), and `shutdown_grace_secs`;
  see [Travix Order Entry](../venues/order-entry/travix.md).
- `Univ3`: `instrument`, `tick_size`, `pool_address`, `executor_address`,
  `target_base_quantity`, and optionally `chain_id` (inferred from
  `instrument`, defaulting to `143`), `factory_address`, `range_tick_spacings`,
  `pending_timeout_secs`, `shutdown_grace_secs`, `max_order_quantity`,
  `max_order_quote_notional`, and `private_key_env`; see
  [UNIV3 Order Entry](../venues/order-entry/univ3.md).
- `Univ4`: `instrument`, `tick_size`, `currency0`, `currency1`, `fee`,
  `tick_spacing`, `executor_address`, `target_base_quantity`, and optionally
  `chain_id` (inferred from `instrument`, defaulting to `143`),
  `pool_manager_address`, `hooks`, `range_tick_spacings`,
  `pending_timeout_secs`, `shutdown_grace_secs`, `max_order_quantity`,
  `max_order_quote_notional`, and `private_key_env`; see
  [UNIV4 Order Entry](../venues/order-entry/univ4.md).
- `Kuru2`, `Crystal`, `Kraken` spot, `Extended` spot, `Okx` spot, `Binance` spot, `Based` spot,
  `Bybit` spot, `Coinbase`, `Univ3`, `Univ4`, and `Polymarket` also take
  `target_base_quantity`, the base balance the account holds when flat. Required
  to trade live: the run starts at the account's base balance minus it. See
  [Position At Startup](../operations/live-strategies.md#position-at-startup).
- `tick_size` is venue metadata for the executable instrument; the runtime
  rounds actor order prices to valid ticks with it.

See [Order Entry](../venues/order-entry/README.md) for each venue's full
configuration.

## Signal Sampling Config

`SignalSamplingConfig` is consumed by the Rust `signal_sampling` binary. Python
`SignalSamplingSpec` emits this shape.

| Field | Required | Meaning |
| --- | --- | --- |
| `signals` | no | Signal definitions available to output columns, samplers, and lookaheads. |
| `output_signals` | yes | Signal IDs to write as columns. |
| `samplers` | no | Samplers that decide when a sample is written, such as `BookSampler`, `TradeSampler`, `ClockSampler`, `EOPSignalSampler`, `ImpulseSampler`, and `EndSampler`. |
| `lookaheads` | no | Lookahead columns: a signal's value at a later time, added to each sample. |
| `feeds` | no | Feed instruments. Python helpers infer these from Signals, samplers, and lookaheads. |
| `feed_settings` | no | Instrument-to-settings map (`max_book_depth_bps`, `seeding_mode`, `trades_lead_the_book`, `caps_book_depth`), matching the strategy config so offline sampling shares the same Engine feed policies as simulation and live runs. `requires_book` has no effect on a sample. |
| `init_ts` | no | Warmup start timestamp. Market data before `start_ts` updates Signals but does not write rows. |
| `start_ts` | no | Sampling start timestamp. |
| `end_ts` | no | Sampling end timestamp. |
| `name` | no | Stable sampling run name used by helper-managed output paths. |
| `output_path` | no | Direct output path, a CSV file or, for `npy`, a directory; must lie inside `SIGNAL_SAMPLING_ROOT` unless overridden with `--output-path`. |
| `output_format` | no | `csv` (the default) or [`npy`](../core-workflow/signal-sampling.md#npy-output). `--format` on the `signal_sampling` command line overrides it. |

Sampler and lookahead objects also use `id` and `type`. Common sampler fields:

| Type | Main fields |
| --- | --- |
| `BookSampler` | `instrument`, `bbo_price_only`, `bbo_quantity_only`, `intra_packet` |
| `TradeSampler` | `instrument`, `min_quantity`, `intra_packet` |
| `ClockSampler` | `interval_ms` |
| `EOPSignalSampler` | `input_signal`, `threshold`, `mode` |
| `ImpulseSampler` | `input_signal` |
| `EndSampler` | none |

Common lookahead fields:

| Type | Main fields |
| --- | --- |
| `TimeLookahead` | `signal`, `seconds` |
| `TradeCountLookahead` | `signal`, `instrument`, `length` |
| `BBOPriceChangeLookahead` | `signal`, `instrument`, `length` |
| `BBOQuantityChangeLookahead` | `signal`, `instrument`, `length` |
| `VolumeLookahead` | `signal`, `instrument`, `volume` |
| `SignalLookahead` | `observation_signal`, `clock_signal`, `threshold_signal` |

## Simulation Config

Strategy simulation is configured separately from `StrategyConfig`. The Python
`StrategySimulation` and `StrategySimulationBatch` helpers write
`simulation.json` plus one or more `strategy.json` files.

Single-case simulation:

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

Top-level simulation fields:

| Field | Required | Meaning |
| --- | --- | --- |
| `strategy_path` | yes for single-case specs | Path to a separate Strategy JSON file. Relative paths resolve from the simulation config directory. |
| `strategy_cases` | yes for batch specs | Cases, each with `strategy_path`, `output`, an optional `name` (default `strategy_<n>`), and optional `starting_positions` that replace the spec's for that case. |
| `starting_positions` | no | Instrument-to-position map, in base units, where every case starts, e.g. `{"KURU2.MONUSDC": -50000}`. Unlisted instruments start flat (zero position). |
| `market_data_root` | yes | Root containing normalized historical market-data files. |
| `instruments` | yes | Feed instruments to replay. |
| `start_ns` | yes | Trading start timestamp in nanoseconds. |
| `end_ns` | yes | Trading end timestamp in nanoseconds. Must be greater than `start_ns`. |
| `init_ns` | no | Warmup timestamp. Must be less than or equal to `start_ns`. |
| `default_tick_size` | yes | Positive default tick size. |
| `tick_sizes` | no | Instrument-specific tick-size overrides. |
| `size_steps` | no | Instrument-specific size steps: every size a reducing actor sends is a whole number of one. Defaults to the instrument's recording (KURU2 and Kuru `size_precision`, Aftermath Perps `lot_size`, HelloTrade `quantity_increment` or else `quantity_precision`, Hyperliquid `sz_decimals`, Lighter `size_decimals`, EdgeX and Extended `size_step`, Kraken `qty_precision`, OKX `lot_size * contract_value`, Binance and Based `step_size`, Bitget and Bybit `qty_step`, Coinbase `base_increment`, Polymarket 0.01-share lot, QFEX `quantity_step`, Travix `quantity_step`). |
| `min_order_notionals` | no | Instrument-specific minimum order values, in quote currency (`notional = price × quantity`). Defaults to the instrument's recording (KURU2 `min_quote_notional`, Crystal `min_size`, Lighter `min_quote_amount`, Kraken `min_quote_amount`, Binance and Based `min_notional`, Bitget and Bybit `min_notional`, Coinbase `quote_min_size`, Travix `min_notional`), where its segments carry it, and for Hyperliquid to the live order entry minimum (10 USDC for main-dex perps, 1 USDC for HIP-4 outcomes). |
| `fees_bps` | no | Instrument-to-fees map, in bps of notional (`price × quantity`), e.g. `{"KURU2.MONUSDC": {"maker": 0, "taker": 1}}` (`maker` = passive resting fill, `taker` = aggressive crossing fill); a negative fee is a rebate (the venue pays you). Each simulated instrument's fees default to its venue's lowest-volume tier (`default_fee_bps` in `crates/venues/src/fees.rs`, or the selected `account_type` tier on Lighter); a side given replaces that side's default. An instrument with no default must give both. Each must be below 100 bps in magnitude, and name a simulated instrument. |
| `include_funding` | no | Replay [settled funding](../operations/data-backfill/README.md#perpetual-funding) on simulated perpetuals and nonzero perpetual starting positions. Unsupported perpetuals fail preflight. Defaults to `false` during archive rollout. Adds `funding_quote` to the summary. |
| `funding_root` | no | Local funding archive root. Defaults to `MONTE_FUNDING_ROOT` when set, otherwise the `univ` sibling of `market_data_root`. |
| `include_yield` | no | Settle [Pendle interest and maturity](../venues/market-data/pendle.md#yield-and-maturity) on simulated Pendle instruments and nonzero Pendle starting positions. Fails when the `pyIndex` history is missing. Defaults to `false`. Adds `yield_quote` to the summary. |
| `yield_fee_rate` | no | Share of `YT` interest Pendle keeps, as a fraction from 0 to below 1. Defaults to `0.05`. |
| `include_markouts` | no | Score simulated fills against each traded instrument's PnL mark (`pnl_mark_signal`, or its default) at `0`, `1`, `2`, `4`, `8`, and `16` s after fill receipt, adding `markouts` and the `pnl_mark_signal` they used to each instrument's `instr_stats` in `summary.json`. Defaults to `false` and is omitted from generated payloads when `false`. |
| `gas` | no | KURU2 instrument-to-gas map, for `direct` order entry. An instrument not listed pays no gas. See [Gas](#gas). |
| `simulator` | yes unless `simulators` is used | Single executable-instrument simulator config. |
| `simulators` | yes unless `simulator` is used | Multiple simulator configs. Use either `simulator` or `simulators`, not both. |
| `output` | no | Output paths for single-case specs. |

A simulated instrument also takes its minimum order quantity from its recording (Kuru `min_size`, HelloTrade `min_quantity`, Lighter `min_base_amount`, EdgeX and Extended `min_order_size`, Kraken `min_base_amount`, OKX `min_size * contract_value`, Binance and Based `min_qty`, Bitget `min_size`, Bybit `min_order_qty`, Coinbase `base_min_size`, Polymarket `min_order_size`, QFEX `min_quantity`, Travix `min_quantity`), where its segments carry it.

### Gas

Each call pays its gas limit times `base_fee_gwei + priority_fee_gwei`, in
MON, valued at `mark_instrument`'s ending PnL mark or at `mon_price`. Requests
are split into calls as live KURU2 order entry splits them.

| Field | Default | Meaning |
| --- | --- | --- |
| `base_fee_gwei` | 100 | Base fee. |
| `priority_fee_gwei` | 0 | Tip. |
| `packed_base`, `packed_per_op`, `ioc` | 420,000, 100,000, 600,000 | Gas limits, as in the venue config's `gas`. |
| `mark_instrument` | the instrument, if its recorded base is MON | Instrument whose PnL mark prices MON. Required otherwise, unless `mon_price` is set. |
| `mon_price` | none | Fixed MON price in quote, in place of `mark_instrument`. |

### Simulator Timing

`latency_model` sets how long requests and responses take, and which clock the
simulator matches on. Its `type` is one of:

| `type` | Fields | Matches on |
| --- | --- | --- |
| `"constant_receive"` | `alo_submit_ms`, `non_alo_submit_ms`, `cancel_ms`, and optional `fill_delta_vs_md_ms` | The recorder's receive time. Latencies run from the request to the market data showing its effect. |
| `"constant_venue"` | `alo_submit_ms`, `non_alo_submit_ms`, `cancel_ms`, `response_ms` | The venue's own time. Latencies run from the request to the venue stamping it, and `response_ms` from the venue stamping any response to the Strategy receiving it. |

```json
"latency_model": {
  "type": "constant_receive",
  "alo_submit_ms": 400,
  "non_alo_submit_ms": 400,
  "cancel_ms": 400
}
```

Use integer milliseconds, including explicit zeroes. ALO (Add Liquidity Only)
is `post_only: true`; every other submit, including an IOC, is non-ALO. Include
any venue speed bump, as Monte adds none. A modify takes the longer of the
replacement's submit latency and the cancel latency.

`fill_delta_vs_md_ms` (default `0`) is the time from the market data that causes
a fill to the Strategy receiving the fill. Use a negative value where your
private fill report arrives before the public trade print. The simulator then
looks ahead in the market data, so each request latency must be at least
`-fill_delta_vs_md_ms`.

`"constant_venue"` needs a venue with a fill model and a feed that can supply
venue timestamps. Check clock alignment and timestamp coverage for your
recording; see [Venue Time](../concepts/execution-and-simulator-semantics.md#venue-time).

See [Latency Parameters](../concepts/execution-and-simulator-semantics.md#latency-parameters)
for choosing a model and for examples, and
[Moving Older Configs](../concepts/execution-and-simulator-semantics.md#moving-older-configs)
if a config is refused for using an old latency setting.

| Field | Default | Meaning |
| --- | --- | --- |
| `instrument` | required | Instrument whose order book the simulator executes against. |
| `latency_model` | required | How long requests and responses take, as above. |
| `level_queue_model` | `"power"` | Level venues only: selects how unexplained cancellations are allocated between ahead of and behind a resting simulated order. `"power"` (default) uses `(ahead / level) ^ level_cancel_ahead_exponent`; `"risk_averse"` allocates cancellations behind first (`share = 0`, advancing only when remaining depth drops below `ahead`). |
| `level_cancel_ahead_exponent` | `2` | Level venues only: exponent `k` used by the `"power"` queue model. Must be positive and finite; `1` spreads cancels evenly through the queue. Cannot be set when `level_queue_model` is `"risk_averse"`. |
| `account_type` | `"premium"` (Lighter only) | Sets the default fee tier. It does not change latency. |
| `order_entry_mode` | `"single_key"` | Lighter Premium accepts `"split_maker_taker"` for independent maker and taker queues. |

`instrument` must be on an order-by-order venue (Kuru, KURU2,
Crystal, Aftermath Perps) or a level venue (Binance, Bitget, Bybit, Coinbase, EdgeX, Extended, Gate,
HelloTrade, Hyperliquid, Kraken, Lighter, OKX, Polymarket, QFEX; see
[Level Venues](../concepts/simulator-fill-model/level-venues.md)); strategy
simulation rejects any other.

See [Execution And Simulator Semantics](../concepts/execution-and-simulator-semantics.md)
for how these fields interact with replay timestamps, fills, and response CSVs.

### Outputs

Each output is optional, and a run writes a file only when
`output` gives its path, so `output` can name any combination of them, or none
(or be left out) to print only the summary. Two outputs of a run cannot share a
path. The Python API always names `summary_json`.

| Field | Meaning |
| --- | --- |
| `actions_csv` | Strategy submit, cancel, modify, and IOC action decisions. |
| `responses_csv` | Simulated order acceptances, rejections, cancel acceptances/rejections, and expirations: every response but fills. A modify is answered by the old order's cancel response and the new order's accept or reject. Rejection rows include a `response_detail` id column. |
| `fills_csv` | Simulated fills, with the same columns as `responses_csv`. |
| `states_csv` | Strategy mode changes: one row when the run is ready and one per mode change, with PnL, high-water mark, drawdown, fair value, and fair value validity. |
| `summary_json` | The case's summary, the same JSON the run prints (for a batch, that case's entry under `strategies`), written once the run succeeds. |

The summary JSON printed by the runner has top-level `num_actions`, `pnl`, `closed_usd`
(cash/realized PnL excluding the marked value of any open ending position,
i.e. `pnl - ending_mark_value`), and `instr_stats`. `num_actions` counts all action
records for the case across instruments, even when `actions_csv` is omitted.
A modify counts as one action and contributes to both the submit and cancel
attempt counters. Each traded instrument in `instr_stats` includes `ending_position`, `num_fills`, `volume`, `pass_volume`
(passive/maker filled base volume), `aggr_volume` (aggressive/taker filled base
volume), `num_submit_attempts`, `num_submit_rejects`, `num_submit_successes`,
`num_cancel_attempts`, `num_cancel_rejects`, `num_cancel_successes`,
`min_position`, `max_position`, and `ending_mark_price`. Positions in
`instr_stats` are that instrument's own position; they are never summed
across instruments, which can trade in different units. With `gas`, the summary
also has `gas_quote` and `pnl_after_gas`, and each listed instrument has
`gas` (`calls`, `gas`, `gas_mon`, `gas_quote`).

## Validation Notes

- `start_ns` must be less than `end_ns`.
- `init_ns`, when present, must be less than or equal to `start_ns`.
- `default_tick_size` must be positive and finite.
- A simulation must specify at least one feed instrument and at least one
  simulator.
- Inline `strategy` objects are not accepted; use `strategy_path`.
- Single-case simulation uses top-level `strategy_path` and `output`.
- Batch simulation uses `strategy_cases`; the runner rejects a mix of
  top-level `strategy_path`/`output` and batch cases.
- Signal references must point to Signals present in the `signals` array.
- Strategy, Actor, and `pnl_monitor_params` keys must be ones they take.
- PnL mark Signal IDs must exist and be valid for the Strategy's
  instruments.

## Related Docs

- [Object Configuration](../architecture/object-configuration.md)
- [SignalSampling](../core-workflow/signal-sampling.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Strategies](../concepts/strategies/README.md)
- [Simulator Fill Model](../concepts/simulator-fill-model/README.md)
