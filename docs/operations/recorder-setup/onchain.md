# On-chain Venue Recording

What the KURU2, Crystal, PENDLE, SLIPSTREAM, UNIV3, and UNIV4 recorders share. Each
venue's recorded instruments key, naming rule, and environment are on its
page:
[KURU2](../../venues/market-data/kuru2.md#recording-and-development),
[Crystal](../../venues/market-data/crystal.md#recording-and-development),
[PENDLE](../../venues/market-data/pendle.md#recording-and-development),
[SLIPSTREAM](../../venues/market-data/slipstream.md#recording-and-development),
[UNIV3](../../venues/market-data/univ3.md#recording-and-development),
[UNIV4](../../venues/market-data/univ4.md#recording-and-development). The
retired Kuru's `kuru_recorder` no longer follows the chain but still runs
backfills; see [Kuru](../../venues/market-data/kuru.md).

Shared settings are in [Live Recording Setup](README.md); these recorders run
on the shared
[on-chain recording engine](../../reference/market-data-spec/onchain-engine.md),
not the rotating writer. None reads a checked-in config.

## Recorded instruments

Each file lists the venue's native IDs, and nothing else:

```json
{"instruments": [{"market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D"}]}
```

- **Lookup:** at startup the recorder reads each market's smart-contract view
  calls on chain. It refuses a market the venue does not list, or two the
  naming rule gives one name.
- **As of which block:** a bounded backfill reads them as of `START_BLOCK`,
  or `END_BLOCK` for a market deployed inside the range; following the chain,
  at the latest block.
- **Instrument IDs** come from each venue's naming rule in `crates/venues`,
  never from the host.

## Market definition

- **Every segment of every stream** carries the market's definition as JSON
  under `market_definition`: the native ID, kind, base and quote assets (the
  traded asset and pricing currency, e.g. `MON` and `USDC`), and the token
  decimal and price scales replay needs to turn raw on-chain integers into
  human-readable prices and sizes, so a market any installation recorded
  replays and registers. PENDLE's definition instead carries fields including
  its market and token addresses, PT/SY/accounting-asset symbols and decimals,
  `is_scaled18`, `expiry`, `scalar_root`, and `market_version`.
- **Older segments** name their market, and the units replay needs, through
  their market directory's `legacy-market.json` sidecar (see
  [Older segments: sidecars](../../architecture/market-definitions.md#older-segments-sidecars)).

## Follow vs backfill

`START_BLOCK` and `END_BLOCK` choose between following the chain and a
bounded backfill: see the
[supervision checklist](README.md#supervision-checklist).

## Chain event stream

Follow-mode on-chain recorders can opt into a push-based block and log stream
with `ONCHAIN_EVENT_STREAM_URL` (`tcp://host:port`, bare `host:port`, or
`unix:///path/to.sock`; empty opts out), and tune the silent-stream read timeout
with `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS` (positive integer seconds,
default `60`; empty uses the default). When `ONCHAIN_EVENT_STREAM_URL` is unset,
recorders follow `monadNewHeads` and query JSON-RPC as before; bounded backfills
ignore `ONCHAIN_EVENT_STREAM_URL`. Incomplete pushed finalized blocks
(`logs_complete: false`) verify the canonical block hash and returned log hashes
against the fallback RPC before applying.

- **Connecting your own listener:** follow the
  [Chain Event Stream Integration Guide](chain-event-stream.md) for architecture,
  integration patterns, a runnable producer example, wire-frame templates, and
  troubleshooting.
- **Engine specification:** see
  [On-chain Recording Engine — Chain Event Stream](../../reference/market-data-spec/onchain-engine.md#chain-event-stream)
  for internal engine integration details, RPC fallback, and fail-fast rules.
