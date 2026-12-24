# Timestamps

- **Live runs on the time the strategy process received each packet,** read
  once per packet and never stepping back. Clock events fire on the wall
  clock.
- **Replay runs on the time the recorder received the data,** assuming the
  strategy would have received it then. On-chain rows with no receive time
  (a backfill, a run's catch-up, a re-fetched window) replay on block time.
- **Receive time, not venue time,** because it orders feeds roughly as a live
  strategy saw them: venue clocks lag and jump, and an on-chain block time is
  a whole second, about 2 s before the recorder can see the block.
- **Replay cannot reproduce the trip from recorder to strategy,** so packets
  replay earlier than live received them, and feeds recorded on different
  hosts can interleave differently.
- **A simulator can match on venue time** on Hyperliquid, Binance perps,
  Bitget, Bybit, Lighter, and OKX, while the strategy stays on receive time; see
  [Venue Time](execution-and-simulator-semantics.md#venue-time).
- **On chain, some things stay on block time:** segment names, the replay
  range filter, and feed age, which is how a recorder behind the chain shows
  up as stale.

Every time recorded on the way from a venue's update to an order and back,
for measuring latency:
[Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps).

Comparing with ordering against clock events:
[Replay vs Live](../architecture/overview.md#replay-vs-live). Feed age limits:
[Feed Validity](../architecture/feed-validity.md#stale).

## Contents

- [Live](#live)
- [Replay](#replay)
- [Recording On-Chain Receive Time](#recording-on-chain-receive-time)
- [On-Chain Replay](#on-chain-replay)
- [Rows Without A Receive Time](#rows-without-a-receive-time)
- [Where Block Time Still Applies](#where-block-time-still-applies)
- [Where This Lives In Code](#where-this-lives-in-code)

## Live

- The strategy process reads its own clock once when a packet comes off NATS
  and uses that one time for everything the packet sets off: `now_ns` (the
  `Now` signal), strategy cycles and action records, the feed gap and feed age
  checks, and the cancels and logs they cause.
- It is held at or after the previous value, so it never steps back, even
  though packets from different recorders arrive out of order and the wall
  clock can be stepped.
- `TimeClock` events fire on the wall clock, whether or not packets arrive:
  the loop waits for a message only until the next clock event is due. Packets always
  go first, so a clock event fires only once no packet is waiting, which can make it
  late while a backlog drains. A clock event runs on the time it fired, read the same
  way.
- The packet still carries the recorder's timestamp. Live, only feed age reads
  it: a feed is stale when the strategy receives its data long after the
  recorder did. See
  [Where Block Time Still Applies](#where-block-time-still-applies).

## Replay

| Venue kind | Time a packet replays at |
|---|---|
| **Off-chain**<br>(Binance, Bitget, Bybit, CDC, Coinbase, Gate, Gum, Hyperliquid, Kraken, KuCoin, Lighter, OKX, PENDLELOB, Polymarket, QFEX, Travix, Upbit, Databento, HelloTrade) | The recorder's receive time, read straight off each row. Rows group into packets by it, segments are named by it, and the replay-range row filter runs on it. |
| **Pyth Pro** | Pyth's channel tick time, `tsUpdateNs`: the same in recording and backfill. Live envelopes carry it as their receive time too. See [Pyth Pro](../venues/market-data/pyth.md#clock-and-latency). |
| **On-chain**<br>(Crystal, Kuru, KURU2, PENDLE, SLIPSTREAM, UNIV3, UNIV4) | The recorder's receive time, `receivedTimestampNs`, or the **block time** for a row recorded without one (backfilled). Rows are read on block time and restamped afterwards; see [On-Chain Replay](#on-chain-replay). |

A websocket recorder reads the clock when the socket read returns the
message's bytes, beneath TLS and websocket framing, so receive time includes
neither those nor the parse. Messages that arrive in one read share its time.

The archived field holding receive time per venue is in the clock-field table
in the [market data spec](../reference/market-data-spec/README.md)
("Timestamp Basis"). Two are not named what you would guess: Databento's
`tsRecvNs` is Databento's gateway rather than our host, and HelloTrade stores
receive time under `timestampNs`.

**Why receive time, not venue time.** It orders feeds roughly the way a live
strategy saw them:

- Venue clocks lag, round to the millisecond, and occasionally jump.
- On-chain block time is a whole second assigned by the chain, and the
  recorder cannot see the block until it is finalized, about 2 s later.
  Replaying a Kuru packet on block time sorts it about 2 s ahead of CEX
  packets that live trading had seen before it.

**What replay cannot reproduce** is the trip from recorder to strategy: each
packet replays that much earlier than a live strategy would have received it,
and where two feeds' recorders are on different hosts, packets that arrived
close together can come out in a different order than live saw them.

## Recording On-Chain Receive Time

- A recorder following the chain stamps each block as it applies it, straight
  after fetching it. That one time goes onto every archived row of the block
  as `receivedTimestampNs` and onto the live envelope as `received_ts_ns`.
- The time is strictly increasing within a run, so two blocks never share
  one. That is what lets replay reconstruct live's packet boundaries (below).
- On-chain recorders publish whole `MarketDataUpdate`s, which carry block
  time inside them, so the live consumer moves them onto the envelope's
  receive time (`MarketDataUpdate::set_timestamp`).

## On-Chain Replay

Packets come out on receive time, in two steps:

1. **Read on block time.** Segments are still named by block time, and the
   row filter for a replay range still runs on it. This is deliberate: a
   restart re-records its open window from the chain, which yields the same
   blocks but not the same receive times, so block time is the only clock a
   backfill and a live recording agree on.
2. **Restamp** (`replay::receive_time::restamp`) onto receive time, which also:
   - **Splits packets per block.** Several blocks often share one
     whole-second block time, so reading on block time glues them into one
     packet. Live sent each block as its own envelope, so replay splits them
     back apart on receive time. This is why receive times must be strictly
     increasing.
   - **Defers across window boundaries.** A block near the end of a replay
     window is received after the window ends; the packet is carried into the
     window its receive time falls in rather than dropped.
   - **Never steps back.** Once a feed has replayed a receive time, a later
     row without one is held at or after it.

## Rows Without A Receive Time

`receivedTimestampNs` is null whenever the data was not received live:

- a bounded backfill,
- the catch-up at the start of a recorder run,
- the open window a recorder re-fetches after a restart,
- any archive written before the field existed.

Those rows replay on block time, subject to the floor above. An archive with
no receive times anywhere replays exactly as it did before the field existed.

## Where Block Time Still Applies

Beyond backfilled rows, these stay on block time:

- **Segment naming and row filtering**, as above. A segment's name describes
  the interval of the clock the file is searched by, which for on-chain venues
  is block time.
- **Feed age**: the strategy's receive time minus the packet's own time.
  Off-chain that is the recorder's receive time. On-chain it is the block time
  (`event_ts_ns` on the envelope): a lagging RPC node hands the recorder old
  blocks, which it receives and stamps late, so by recorder receive time they
  would look fresh. Block time catches a recorder that has fallen behind the
  chain. See [Feed Validity](../architecture/feed-validity.md#stale).
- **PENDLELOB fills:** each fill stores its block time in `timestampNs`, and
  live and replay updates expose it as `venue_timestamp_ns` when it differs
  from receive time. `PENDLELOB` book snapshots stay on receive time.

## Where This Lives In Code

| Concern | Location |
|---|---|
| Recorder stamping, archive and live | `crates/market_data/src/onchain/engine.rs` |
| Replay restamping | `crates/market_data/src/replay/receive_time.rs` |
| Live envelope parsing and restamping | `crates/market_data/src/live_consume.rs` |
| Live strategy time | `set_live_now_ns` in `crates/engine/src/market_data_engine.rs`, set per packet and clock event in `crates/runtime/src/bot/mod.rs` and `crates/runtime/src/bot/live.rs` |
| Feed age | `update_feed_age` in `crates/runtime/src/bot/mod.rs` |
| Per-venue field table, archive format | [Market data spec](../reference/market-data-spec/README.md) |

[Replay vs Live](../architecture/overview.md#replay-vs-live) covers a separate question: how packets
are ordered against clock events at a given timestamp. This page covers where
the timestamp comes from.
