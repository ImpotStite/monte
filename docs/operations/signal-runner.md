# Headless Signal Runner

`monte_signal_runner` runs a configured [Signal Graph](../concepts/signals.md)
over live NATS market data and streams named Signal outputs to external
consumers — without actors, order managers, wallets, or venue order entry.

It drives the same `MarketDataEngine`, `VenueEventLoop`, and
[Feed Validity](../architecture/feed-validity.md) rules as `monte_bot`, so
live Signal values match offline [Signal Sampling](../core-workflow/signal-sampling.md)
and [Strategy Simulation](../core-workflow/build-a-strategy.md).

## Contents

- [Quickstart (5-Minute Local Setup)](#quickstart-5-minute-local-setup)
- [Architecture](#architecture)
- [Configuration Schema](#configuration-schema)
  - [Building Configs In Python](#building-configs-in-python)
- [CLI Reference](#cli-reference)
- [Output Sinks](#output-sinks)
- [Output Envelope Format](#output-envelope-format)
  - [Reconnect And Consumer Contract](#reconnect-and-consumer-contract)
  - [Consumer Integration Examples](#consumer-integration-examples)
- [Evaluation, Throttling, And Validity Semantics](#evaluation-throttling-and-validity-semantics)
- [Common Deployment Recipes](#common-deployment-recipes)
- [Troubleshooting](#troubleshooting)
- [Extension Repo Usage](#extension-repo-usage)

## Quickstart (5-Minute Local Setup)

Go from a fresh checkout to streaming live Signal envelopes in four steps:

1. **Build the release binary:**

   ```sh
   cargo build --release -p monte-runtime --bin monte_signal_runner
   ```

2. **Create a minimal `signal_runner.json`** using the `stdout` sink (`feeds`
   are inferred automatically from `signals`):

   ```json
   {
     "group": "fair_values",
     "signals": [
       {
         "id": "Midpoint:btc",
         "type": "Midpoint",
         "instrument": "BINANCE.BTCUSDT"
       }
     ],
     "outputs": [
       {
         "name": "btc_mid",
         "signal_id": "Midpoint:btc"
       }
     ],
     "sink": {
       "type": "stdout"
     }
   }
   ```

   Or generate the same file deterministically from Python with
   `monte.signal_runner` (see [Building Configs In Python](#building-configs-in-python)):

   ```sh
   PYTHONPATH=src python3 -c '
   from pathlib import Path
   from monte.signal_runner import SignalOutput, SignalRunnerConfig, StdoutSink
   from monte.signals import Midpoint

   cfg = SignalRunnerConfig(
       group="fair_values",
       outputs=[SignalOutput(name="btc_mid", signal=Midpoint("BINANCE.BTCUSDT"))],
       sink=StdoutSink(),
   )
   Path("signal_runner.json").write_text(cfg.to_json() + "\n", encoding="utf-8")
   '
   ```

3. **Validate offline** without connecting to NATS or opening the sink. This
   checks JSON schema, `SignalGraph` wiring, `TimeClock` configuration, and
   derived NATS market-data subjects:

   ```sh
   target/release/monte_signal_runner \
     --config signal_runner.json \
     --validate-only
   ```

   Expected output on `stdout`:

   ```text
   valid signal runner config: signal_runner.json group=fair_values outputs=1 subjects=md.binance.btcusdt.default
   ```

4. **Run locally** against a local unauthenticated NATS server carrying live
   recorder streams:

   ```sh
   target/release/monte_signal_runner \
     --config signal_runner.json \
     --nats-url nats://127.0.0.1:4222 \
     --allow-unauthenticated-nats
   ```

   Newline-delimited JSON (NDJSON) envelopes stream to `stdout` (pipe to `jq .`
   to inspect), while startup lines, Feed validity notices, and periodic status
   lines go to `stderr`. Once outputs match expectations, switch `sink` to
   `unix`, `tcp`, or `nats`, remove `--allow-unauthenticated-nats`, and supply
   authenticated NATS credentials via `NATS_URL` or `--secrets-env`.

## Architecture

```mermaid
flowchart LR
    Rec[Recorders] --> NATS[(NATS Live Stream)]
    NATS --> Consume[live_consume::NatsClient]
    Consume --> Health[FeedHealth: staleness, silence, gaps]
    Health --> Loop[VenueEventLoop]
    Loop --> Engine[MarketDataEngine: Feeds + SignalGraph]
    Engine --> Gate[Per-output throttle, deadband, validity gate]
    Gate --> Sink[Sink: NATS / TCP / Unix / Stdout]
```

- **No execution path:** no actors, signing keys, wallet locks, or post-trade
  files are created.
- **Clean stream separation:** operational logs (startup version line, feed
  validity notices, periodic status lines, shutdown summary) are written to
  `stderr` so `stdout` remains pure newline-delimited JSON when using the
  `stdout` sink.

## Configuration Schema

A `SignalRunnerConfig` JSON document rejects unknown fields
(`deny_unknown_fields`) at every level:

```json
{
  "group": "fair_values",
  "feeds": [
    { "instrument": "BINANCE.BTCUSDT" },
    { "instrument": "OKX.BTCUSDTP" }
  ],
  "signals": [
    {
      "id": "Midpoint:0123456789abcdef",
      "type": "Midpoint",
      "instrument": "BINANCE.BTCUSDT"
    }
  ],
  "outputs": [
    {
      "name": "btc_mid",
      "signal_id": "Midpoint:0123456789abcdef",
      "min_publish_interval_ms": 25,
      "min_delta": 0.05
    }
  ],
  "sink": {
    "type": "nats",
    "subject_prefix": "signal"
  },
  "onchain_blocks": "finalized",
  "max_book_depth_bps": 200.0,
  "feed_overrides": {
    "BINANCE.BTCUSDT": {
      "channel": "bbo",
      "stale_age_seconds": 5.0,
      "max_feed_silence_seconds": 15.0
    }
  },
  "stale_feed_age_seconds": 30.0,
  "max_feed_silence_seconds": {
    "OKX.BTCUSDTP": 30.0
  }
}
```

### Top-level fields

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `group` | string | Yes | Non-empty ASCII subject token (`[A-Za-z0-9_-]+`) naming this runner's output namespace. |
| `feeds` | array of `{instrument}` | No | Market-data Feeds to construct and subscribe to. When omitted or empty, inferred from the instruments subscribed by `signals`. When provided, must cover every instrument subscribed by `signals`. |
| `feed_settings` | map keyed by instrument | No | [Per-instrument Feed settings](../concepts/strategies/config.md#feed-settings) control seeding, whether trades lead the book, depth caps, and the silence limit (`max_feed_silence_seconds`, which the top-level map and `feed_overrides` replace). Per-instrument `max_book_depth_bps` takes precedence over the top-level value. |
| `feed_overrides` | map `<instrument> -> {channel?, subject?, stale_age_seconds?, max_feed_silence_seconds?}` | No | Per-instrument stream, staleness, and silence overrides. `channel` (lowercase `[a-z0-9_]` without leading/trailing `_`) and `subject` (concrete NATS subject with no wildcards or whitespace) are mutually exclusive; `stale_age_seconds` (`> 0`, `<= 86400`) overrides top-level `stale_feed_age_seconds` (and default silence limit when no silence override is set for that Feed); `max_feed_silence_seconds` (`> 0`, `<= 86400`) overrides the Feed's silence timeout and cannot be combined with a top-level `max_feed_silence_seconds` entry for the same instrument. |
| `signals` | array of `SignalConfig` | No | Signal definitions forming the `SignalGraph`. Validated for known types, dependency existence, and acyclicity. |
| `outputs` | array of `SignalOutputConfig` | Yes | Non-empty list of named outputs to stream. |
| `sink` | `SignalSinkConfig` | Yes | Output transport (`nats`, `tcp`, `unix`, or `stdout`). |
| `onchain_blocks` | `"finalized"` \| `"proposed"` | No | Live stream channel for on-chain venue Feeds (`default` vs `proposed`). Defaults to `"finalized"`. Off-chain Feeds read `default` unless overridden via `feed_overrides` or `subjects`. |
| `max_book_depth_bps` | number (`>= 0`) | No | Default level-venue book depth cap in basis points (`0` keeps every level; omitted uses Monte's default). |
| `max_feed_silence_seconds` | map `<instrument> -> number` | No | Backwards-compatible top-level per-instrument silence timeout overrides in seconds (`> 0`, `<= 86400`). Cannot specify an instrument that already sets `feed_overrides.<instrument>.max_feed_silence_seconds`. Defaults to the Feed's effective `stale_age_seconds` off-chain and `60 + stale_age_seconds` on-chain. |
| `stale_feed_age_seconds` | number (`> 0`, `<= 86400`) | No | Default arriving-data age limit in seconds before marking a Feed stale. Defaults to `30.0`. |
| `subjects` | array of string | No | Explicit NATS subscription subjects overriding automatic derivation from `feeds`, `feed_overrides`, and `onchain_blocks`. Explicit non-default concrete channels (such as `md.binance.btcusdt.bbo` or `md.binance.*.bbo`) are accepted; wildcards spanning multiple channels (such as `md.binance.btcusdt.*` or `md.>`) and overlapping patterns are rejected. Incoming messages on unexpected subjects for tracked Feeds are ignored. |

### Output entries (`outputs[]`)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | string | Yes | Unique ASCII subject token (`[A-Za-z0-9_-]+`) identifying this output within `group`. |
| `signal_id` | string | Yes | `SignalId` present in `signals`. |
| `min_publish_interval_ms` | integer (`>= 0`) | No | Minimum elapsed milliseconds between emitted values while validity is unchanged. |
| `min_delta` | number (`> 0`) | No | Minimum absolute difference from the last published numeric value required before emitting again while validity is unchanged. |

### Building Configs In Python

Use `monte.signal_runner` to build deterministic configs directly from Python
`Signal` objects, collecting transitive signal dependencies and inferring
`feeds` automatically:

```python
from monte.signal_runner import NatsSink, SignalOutput, SignalRunnerConfig
from monte.signals import Constant, EMA, LinearCombination, Midpoint, TimeClock

btc_mid = Midpoint("BINANCE.BTCUSDT")
okx_mid = Midpoint("OKX.BTCUSDTP")
clock = TimeClock(0.5)
btc_ema = EMA(btc_mid, clock, Constant(10.0))
fair_value = LinearCombination(weights=[0.6, 0.4], signals=[btc_ema, okx_mid])

config = SignalRunnerConfig(
    group="fair_values",
    outputs=[
        SignalOutput(
            name="btc_fair_value",
            signal=fair_value,
            min_publish_interval_ms=25,
            min_delta=0.05,
        ),
    ],
    sink=NatsSink(subject_prefix="signal"),
)

# Validate generated JSON against the Rust binary before deploying:
print(config.validate_with_binary())
```

## CLI Reference

```sh
target/release/monte_signal_runner \
  --config /path/to/signal_runner.json \
  --nats-url nats://user:pass@127.0.0.1:4222
```

| Flag | Description |
| --- | --- |
| `--config <PATH>` | Required path to `SignalRunnerConfig` JSON. |
| `--validate-only` | Validate config schema, `SignalGraph`, `TimeClock` configuration, and NATS subject mapping, then exit without connecting to NATS or opening the sink. |
| `--secrets-env <PATH>` | Load environment variables (such as `NATS_URL`) from a dotenv file before resolving NATS credentials (also accepts `--env-file`). |
| `--nats-url <URL>` | NATS server URL (also accepts `--nats-addr`). Falls back to `NATS_URL`, then `NATS_ADDR`, then `nats://127.0.0.1:4222`. |
| `--allow-unauthenticated-nats` | Allow connecting to NATS without user/password or token credentials in `NATS_URL`. Required for local unauthenticated NATS servers, matching `monte_bot`. |
| `--subject <SUBJECT>` | Repeatable explicit market-data subscription subject overriding `config.subjects` and automatic derivation. |
| `--max-packets <N>` | Stop cleanly after processing `N` market-data packets. `--max-packets 0` assembles the engine and exits without connecting to NATS. |
| `--max-messages <N>` | Stop cleanly after receiving `N` NATS messages (including heartbeats and empty envelopes). `--max-messages 0` assembles the engine and exits without connecting to NATS. |
| `--status-every-messages <N>` | Print a status line to `stderr` every `N` NATS messages (`0` disables; default `1000`). |
| `--busy-poll` | Spin on the NATS socket instead of sleeping in the kernel (dedicates a CPU core for lower tail latency). |
| `--pin-cpu <CPU>` | Pin the main event-loop thread to a CPU core (Linux only). |

`SIGINT` and `SIGTERM` trigger a graceful shutdown that flushes buffered sink
output before exiting.

## Output Sinks

| `sink.type` | Fields | Wire framing | Backpressure & reconnect |
| --- | --- | --- | --- |
| `"nats"` | `subject_prefix` (optional, default `"signal"`) | One UTF-8 JSON envelope published on `<prefix>.<group>.<name>`. | Dedicated background publisher thread with bounded queue; answers server pings, logs permission denials on powers of two, reconnects with backoff even during market silence, and replays the latest envelope per output in strictly ascending `sequence` order after reconnect. Synchronous drops do not advance runner publish state and schedule a bounded retry even during market silence. |
| `"tcp"` | `addr` (`host:port`) | Newline-delimited JSON (`\n`) written with `TCP_NODELAY` (runner connects out to the consumer's listening socket). | Dedicated background writer thread with bounded queue, 2 s bounded connect and write timeouts (so a blackholed peer cannot hang startup or shutdown), and peer-disconnect detection; reconnects with backoff even during silence and replays the latest envelope per output (including `valid: false`) in strictly ascending `sequence` order after reconnect. |
| `"unix"` | `path` (Unix platforms only) | Newline-delimited JSON (`\n`) over a `UnixStream` (runner connects out to the consumer's listening socket). | Same non-blocking background writer, reconnect, and ascending-sequence current-state replay behavior as `tcp`. |
| `"stdout"` | *(none)* | Newline-delimited JSON (`\n`) flushed per envelope to `stdout`. | Handles `BrokenPipe` cleanly without panicking; operational logs go to `stderr`. |

## Output Envelope Format

Every emitted update is serialized as a JSON object with `schema_version: 1`:

```json
{
  "schema_version": 1,
  "session_id": "signal_runner-12345-1730000000000000000",
  "sequence": 1,
  "group": "fair_values",
  "name": "btc_mid",
  "signal_id": "Midpoint:0123456789abcdef",
  "value": 101250.5,
  "valid": true,
  "event_ts_ns": 1730000000000000000,
  "received_ts_ns": 1730000000001200000,
  "published_ts_ns": 1730000000001245000
}
```

- `session_id`: unique per-runner session identifier generated at startup so
  downstream consumers can detect runner restarts.
- `sequence`: strictly increasing per `session_id` starting at `1` across
  emitted envelopes so consumers can order updates and detect in-transit drops.
- `value`: JSON number (`SignalValue::Number` / `SignalValue::Integer`), JSON
  string (`SignalValue::Text`), or `null` when `valid` is `false`.
- `valid`: `true` only when the Signal's own `is_valid` is `true`, its numeric
  value (if any) is finite, **and** every Feed instrument that the Signal
  transitively depends on is valid (`MarketDataEngine::feed_is_valid`).
- `event_ts_ns`: source event timestamp (or packet receive timestamp / scheduled
  `TimeClock` boundary when no source event timestamp is carried).
- `received_ts_ns`: monotonic local wall timestamp when the runner took the
  envelope or timed event.
- `published_ts_ns`: local wall timestamp when the output envelope was stamped
  for emission (`>= received_ts_ns`).

### Reconnect And Consumer Contract

- `sequence` is strictly increasing per `session_id` across all emitted
  envelopes from that runner.
- On reconnect, the sink replays the latest known state per output in strictly
  ascending `sequence` order (including `valid: false` invalidations).
- Every downstream consumer (in Rust, Go, Python, C++, TypeScript, or any other
  language) should follow the same four-step state machine:
  1. **Detect runner restarts via `session_id`:** when `session_id` changes for
     a `group`, reset stored high-water marks and clear all cached values for
     that `group` so stale values from the previous process never linger.
  2. **Deduplicate reconnect replays per `(session_id, group, name)`:** apply
     an envelope only when `sequence > last_seen` (do not require
     `sequence == last_seen + 1`). This keeps stateful Signals idempotent,
     handles subset subscriptions cleanly, and prevents reconnect replays from
     re-triggering one-shot impulse Signals.
  3. **Clear immediately when `valid` is `false`:** drop or disable the Signal
     at once (`value` is `null`) — never hold onto the previous numeric value.
  4. **Enforce an independent receiver-side staleness TTL:** treat a cached
     value as unavailable when `now_ns - received_at_ns > ttl_ns` (monotonic
     local clock) or `now_ns - published_ts_ns > ttl_ns` (wall clock on
     time-synced hosts), so a dead runner or severed connection never leaves an
     old value active. Size `ttl_ns` above the output's expected quiet interval
     (or include a `TimeClock`-driven liveness Signal if an output can stay
     unchanged for long periods).

### Consumer Integration Examples

#### Python TCP / Unix NDJSON Consumer

For `tcp` and `unix` sinks, your bot **listens** on the configured socket and
`monte_signal_runner` connects out to it (reconnecting automatically with
backoff if your bot restarts). This self-contained standard-library consumer
implements the four-step contract above:

```python
import json, socket, time

class SignalCache:
    def __init__(self, ttl_ns: int = 5_000_000_000) -> None:
        self.ttl_ns = ttl_ns
        self.session_by_group: dict[str, str] = {}
        self.last_seq: dict[tuple[str, str, str], int] = {}
        self.values: dict[tuple[str, str], tuple[object, int]] = {}

    def apply(self, env: dict) -> None:
        if env.get("schema_version") != 1:
            return
        sid, grp, name, seq = env["session_id"], env["group"], env["name"], env["sequence"]
        # 1. Detect runner restart: reset per-group high-water marks and clear stale values.
        if self.session_by_group.get(grp) not in (None, sid):
            self.last_seq = {k: v for k, v in self.last_seq.items() if k[1] != grp}
            self.values = {k: v for k, v in self.values.items() if k[0] != grp}
        self.session_by_group[grp] = sid
        # 2. Deduplicate reconnect replays per (session_id, group, name).
        if seq <= self.last_seq.get((sid, grp, name), 0):
            return
        self.last_seq[(sid, grp, name)] = seq
        # 3. Immediately clear/disable on valid=false; never keep a previous numeric value.
        if not env["valid"]:
            self.values.pop((grp, name), None)
            return
        self.values[(grp, name)] = (env["value"], time.monotonic_ns())

    def get(self, group: str, name: str):
        # 4. Enforce independent staleness TTL (or check time.time_ns() - published_ts_ns).
        entry = self.values.get((group, name))
        if entry is None or time.monotonic_ns() - entry[1] > self.ttl_ns:
            return None
        return entry[0]

cache = SignalCache(ttl_ns=5_000_000_000)
with socket.create_server(("127.0.0.1", 9100)) as server:
    # For a Unix sink, bind socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) instead.
    while True:
        conn, _ = server.accept()
        with conn, conn.makefile("r", encoding="utf-8") as stream:
            for line in stream:
                if line.strip():
                    cache.apply(json.loads(line))
```

In a multi-threaded bot, protect `SignalCache` with a lock (or run `apply` and
`get` on the same event loop). On time-synced or single-host deployments, you
can also drop envelopes on arrival when `time.time_ns() - env["published_ts_ns"] > ttl_ns`
to bound transport queueing delay.

#### NATS Subject Subscription Pattern

With `"sink": {"type": "nats"}`, subscribe to either an entire group
(`signal.<group>.>`) or a specific output (`signal.<group>.<name>`) and feed
decoded payloads into the same `SignalCache`:

```python
import asyncio, json, nats

async def consume_nats(cache: SignalCache) -> None:
    nc = await nats.connect("nats://user:pass@127.0.0.1:4222")
    # Use "signal.<group>.>" for every output or "signal.<group>.<name>" for a subset.
    sub = await nc.subscribe("signal.fair_values.>")
    async for msg in sub.messages:
        cache.apply(json.loads(msg.data))
```

Because `sequence` increments globally across all outputs in a runner's
`session_id`, a consumer subscribed to a subset of outputs (such as
`signal.fair_values.btc_mid`) legitimately observes gaps whenever other outputs
emit in between — and reconnect replays likewise skip superseded sequence
numbers. Tracking `sequence > last_seen` per `(session_id, group, name)` rather
than expecting contiguous `last_seen + 1` handles subset subscriptions and
reconnect resyncs cleanly while still blocking duplicate replays.

## Evaluation, Throttling, And Validity Semantics

1. **End-of-Packet (EOP) emission:** After every update in a `MarketDataPacket`
   is applied and `on_before_end_of_packet` settles — and **before**
   `on_after_packet` clears impulse Signals — all outputs are evaluated.
2. **Health maintenance and `TimeClock` callbacks:** Due Feed health maintenance
   (expired gap-hold releases, silence checks, trailing throttled publishes,
   and bounded retries for synchronously rejected sink emissions)
   runs immediately without waiting for queued NATS packets to drain, applying
   both gap-hold releases and silence holds before evaluating outputs once.
   `TimeClock` callbacks prefer draining buffered packets first (up to a bounded
   batch cap so bursts cannot starve clocks), then run `on_time_clock`,
   `on_before_end_of_packet`, output evaluation, `on_time_clock_cleanup`, and
   `on_after_packet`.
3. **Per-output transitive Feed validity:** Each output tracks the exact set of
   Feed instruments subscribed by its Signal and transitive Signal dependencies.
   While any of those Feeds is unseeded, stale (late data or silent), gapped
   (skipped `publisher_sequence`), or crossed, that output is treated as invalid
   without affecting outputs whose Feeds remain healthy. Strictly older
   out-of-order off-chain packets within the same publisher session are dropped
   so delayed data cannot overwrite a fresh book.
4. **Immediate validity-transition emission:** Any transition between
   `valid: true` and `valid: false` (whether from Signal logic such as
   `Cond(..., Invalid())` or from Feed staleness, silence, gaps, crossing, or
   recovery) publishes **immediately**, bypassing both `min_publish_interval_ms`
   and `min_delta`. Outputs stay silent at startup until first valid, and do not
   re-emit repeated `valid: false` envelopes while already invalid.
5. **Deadband and trailing-edge throttle:** While an output remains valid and
   its value changes (or an impulse Signal marks itself dirty), `min_delta`
   compares `abs(current - last_published)` against the threshold so gradual
   drift still publishes once cumulative movement reaches `min_delta`, and
   `min_publish_interval_ms` compares elapsed time since the last emission.
   Updates suppressed solely by `min_publish_interval_ms` schedule a trailing
   flush once the interval elapses.

## Common Deployment Recipes

### Alternate Channel Or Custom NATS Subject

Use `feed_overrides` when a Feed should read a non-default live channel (such
as `.bbo`) or a custom concrete NATS subject, or when one Feed needs a tighter
staleness limit than `stale_feed_age_seconds`:

```json
{
  "group": "fair_values",
  "signals": [
    {
      "id": "Midpoint:btc",
      "type": "Midpoint",
      "instrument": "BINANCE.BTCUSDT"
    },
    {
      "id": "Midpoint:okx",
      "type": "Midpoint",
      "instrument": "OKX.BTCUSDTP"
    }
  ],
  "outputs": [
    { "name": "btc_mid", "signal_id": "Midpoint:btc" },
    { "name": "okx_mid", "signal_id": "Midpoint:okx" }
  ],
  "feed_overrides": {
    "BINANCE.BTCUSDT": {
      "channel": "bbo",
      "stale_age_seconds": 5.0,
      "max_feed_silence_seconds": 15.0
    },
    "OKX.BTCUSDTP": {
      "subject": "custom.md.okx.btcusdtp.bbo",
      "stale_age_seconds": 5.0
    }
  },
  "sink": { "type": "nats" }
}
```

- `channel` appends `.<channel>` to the standard market-data subject
  (`md.binance.btcusdt.bbo`); `subject` specifies an exact concrete NATS
  subject without wildcards (`*`, `>`). Set `channel` or `subject`, not both.
- `stale_age_seconds` overrides `stale_feed_age_seconds` for that Feed and also
  sets its default silence limit when neither `max_feed_silence_seconds` nor
  `feed_overrides.<instrument>.max_feed_silence_seconds` is set for that
  instrument.
- `max_feed_silence_seconds` sets that Feed's silence timeout directly inside
  `feed_overrides` (do not also list the same instrument in top-level
  `max_feed_silence_seconds`).
- In Python, pass `feed_overrides={"BINANCE.BTCUSDT": SignalRunnerFeedOverride(channel="bbo", stale_age_seconds=5.0, max_feed_silence_seconds=15.0)}`.

### On-Chain Proposed Blocks

To follow on-chain recorders' [proposed channel](../glossary.md#market-data-recording)
(`.proposed`) instead of finalized blocks (`.default`), set
`"onchain_blocks": "proposed"`:

```json
{
  "group": "monad_fair",
  "signals": [
    {
      "id": "Midpoint:kuru_mon",
      "type": "Midpoint",
      "instrument": "KURU2.MONUSDC"
    }
  ],
  "outputs": [
    {
      "name": "kuru_mon_mid",
      "signal_id": "Midpoint:kuru_mon"
    }
  ],
  "onchain_blocks": "proposed",
  "sink": {
    "type": "unix",
    "path": "/run/monte/signals.sock"
  }
}
```

- Off-chain Feeds in the same config stay on `.default` unless overridden via
  `feed_overrides`.
- When a proposal is abandoned, the recorder publishes a resync on a new
  `publisher_session_id` and `monte_signal_runner` automatically re-seeds the
  Feed from it.

### Tuning Deadband And Throttling

Combine `min_delta` and `min_publish_interval_ms` on an output entry to cut
downstream churn without sacrificing correctness or freshness:

```json
{
  "name": "btc_mid",
  "signal_id": "Midpoint:btc",
  "min_publish_interval_ms": 25,
  "min_delta": 0.05
}
```

- **Cumulative deadband (`min_delta`):** compares
  `abs(current - last_published) >= min_delta`, so small price moves are
  filtered out while gradual drift still emits as soon as cumulative movement
  reaches `min_delta`. Leave `min_delta` unset for one-shot impulse Signals or
  text outputs.
- **Trailing-edge throttle (`min_publish_interval_ms`):** caps steady-state
  publish rate during bursts. Updates suppressed solely by the cooldown
  schedule a **trailing-edge flush** once the interval elapses (preserving the
  triggering `event_ts_ns` unless superseded), so consumers never stay pinned
  to a pre-burst value.
- **Validity flips bypass both:** every `valid: true -> false` invalidation and
  `valid: false -> true` recovery emits immediately regardless of `min_delta`
  or `min_publish_interval_ms`.

### Low-Latency Host Tuning

On Linux production hosts, pair `--busy-poll` with `--pin-cpu N` on an isolated
core to eliminate socket wake-up jitter:

```sh
target/release/monte_signal_runner \
  --config /etc/monte/signal_runner.json \
  --secrets-env /etc/monte/nats.env \
  --busy-poll \
  --pin-cpu 6
```

- Reserve CPU `N` with kernel/systemd isolation (avoid CPU 0 and avoid sharing
  a physical core's hyperthread sibling with another spinning process; see
  [CPU isolation](host-tuning.md#cpu-isolation)).
- `--pin-cpu` pins the main market-data and Signal evaluation loop. Background
  sink I/O (`nats`, `tcp`, `unix`) runs on its own thread so slow consumers or
  reconnects never block the pinned loop.
- On the same host, use `unix` or loopback `tcp` for minimal transport hop
  latency, or `nats` when multiple independent consumers fan out from one
  runner.

## Troubleshooting

| Symptom / Error | Likely Cause | Resolution |
| --- | --- | --- |
| `subjects match feed <instrument> on more than one channel` | An explicit `subjects` or `--subject` wildcard (such as `md.binance.btcusdt.*` or `md.>`) matches more than one live stream channel for a Feed. | Name the channel explicitly (for example `md.binance.*.bbo` or `md.binance.btcusdt.default`), or remove `subjects` and set per-instrument `feed_overrides` (`channel` or concrete `subject`). |
| `monte_signal_runner requires credentials in NATS_URL ...` | NATS credential enforcement is enabled by default and the resolved URL has no `user:pass@` or `token@`. | For local unauthenticated testing, pass `--allow-unauthenticated-nats`. For production, supply authenticated credentials in `NATS_URL`, `--nats-url`, or `--secrets-env` (see [NATS Authentication](nats-server.md#authentication)). |
| Output never emits, or `waiting_for_feeds=[...]` appears in the `stderr` status line | Outputs stay silent at startup until first valid; listed Feeds are unseeded, silent, stale, gapped (held 10 s on skipped `publisher_sequence`), or crossed. | Run `--validate-only` to check the resolved `subjects=...` list against what the recorder publishes (`feed_overrides` / `onchain_blocks`), and inspect `stderr` for `stale`, `lost ... message`, `crossed`, or `ignored envelope ... on unexpected subject` logs. |
| `dropped > 0` in the `stderr` status line (or `sink dropped ... signal envelope(s)`) | Consumer stalled, disconnected, or fell behind, saturating the bounded background sink queue (`16,384` envelopes) or hitting stream write timeouts / NATS publish errors. | Check consumer liveness, socket/NATS connectivity, and consumer read throughput, or raise `min_publish_interval_ms` / `min_delta`. The runner stays non-blocking, retries synchronously rejected emits with bounded backoff (50 ms to 1 s) so validity transitions are preserved even during silence, and replays the latest envelope per output in ascending `sequence` order after reconnect. |

## Extension Repo Usage

[Extension repos](../core-workflow/extension-repo.md) with custom Rust Signals
can expose a custom `monte_signal_runner` binary using the same library
entrypoint pattern as `monte_bot`:

```rust
use monte_core::build_info::ExtensionBuildInfo;
use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    monte_runtime::signal_runner::run_cli_with_extension(
        env::args().skip(1),
        &my_signals::signal_registry(),
        ExtensionBuildInfo::new(env!("CARGO_PKG_NAME"), env!("EXTENSION_GIT_COMMIT")),
    )
}
```

When validating Python configs against your extension binary, set
`MONTE_SIGNAL_RUNNER_BINARY=/path/to/monte_signal_runner` (or
`MONTE_CARGO_MANIFEST_PATH=/path/to/extension/Cargo.toml`).
