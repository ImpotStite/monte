# Simulator Fill Model

- **Queue position decides fills.** On an order-by-order venue a simulated
  order queues behind the named real orders at its price; on a level venue
  its place is an estimate.
- **A trade through our price fills us at our limit price,** best price
  first, and never for more than the trade's quantity.
- **A trade at our price fills us only once the queue ahead is used up.** A
  trade that names no resting order fills only simulated orders at the front
  of the level.
- **Crossing and IOC orders fill at once against visible real liquidity,** at
  the resting real order's price. Liquidity they take stays taken, and an
  IOC's unfilled remainder expires.
- **The model is deterministic and simplified:** simulated orders never match
  each other, only [GTC](../../trading-primer.md#7-quant-jargon-cheat-sheet)
  (Good-Til-Canceled resting limit) and IOC orders are supported, and fills pay
  the instrument's maker or taker fee (plus gas only where `gas` lists the
  instrument).

Read [Execution And Simulator Semantics](../execution-and-simulator-semantics.md)
first for the simulation loop and latency. Level venues:
[Level Venues](level-venues.md) and
[Level Venue Measurements](level-venue-measurements.md).

When adding a venue or changing fill rules, use the
[Simulator Invariants](../../checklists/simulator-invariants.md) checklist.

## Contents

- [Scope](#scope)
- [Queue Model](#queue-model)
- [Passive Fills](#passive-fills)
  - [Same-Price Corner Case](#same-price-corner-case)
- [Crossing Submissions](#crossing-submissions)
- [IOC Submissions](#ioc-submissions)
- [Logs](#logs)
- [Current Assumptions](#current-assumptions)

## Scope

- **Same interfaces as live.** The simulator consumes the same normalized
  market-data packets as live code and emits the same order events as a live
  venue adapter: accepts, rejects, cancels, and fills.
- **Deterministic** for a fixed market-data input, simulator config, strategy
  config, and software version.
- **Queue position decides fills.** How the simulator finds it depends on the
  venue:

| Venue kind | Venues | Queue position |
| --- | --- | --- |
| Order-by-order | Aftermath Perps, Kuru, KURU2, Crystal | Behind the named resting orders ([Queue Model](#queue-model)) |
| Level | Arcus, ATLAS, Based, Binance, Bitget, Bullet, Bybit, CDC, Coinbase, EdgeX, Extended, Gate, HelloTrade, Hyperliquid, Kalshi, Kraken (spot), Kraken Futures, KuCoin, Lighter, OKX, Ondo, Polymarket, QFEX, Travix, Upbit | Estimated from the levels ([Level Venues](level-venues.md)) |
| Pendle LOB | PENDLELOB | Estimated by implied-APY bucket ([Level Venues](level-venues.md#pendle-lob-apy-keyed-levels)) |
| AMM curve | UNIV3, UNIV4 (`Clmm`), PENDLE (`PendleAmm`, IOC swaps only) | No FIFO queue; IOC swaps walk the drawn curve levels (UNIV3/UNIV4 also allow resting range orders with no queue ahead; PENDLE rejects passive orders) |

Strategy simulation rejects a simulator on any other instrument, including
Databento (no queue model wired in) and SLIPSTREAM (dynamic fees).

## Queue Model

Orders at each price level fill in FIFO (price-time priority) order: earlier
resting orders execute before later ones. The source book is held as real
orders keyed by side, price, and source order ID. Snapshots rebuild the real
queues; incremental updates insert, resize, move, or remove individual real
orders.

- **Joining.** An accepted simulated limit order attaches behind the last real
  order at its price, or at the front of the level if there is none. Simulated
  orders with the same attachment keep their submission order.
- **Reanchoring.** When a real order is removed, simulated orders behind it
  move behind the previous real order at that level, or to the front if there
  is none.
- **Stale orders.** Each update also removes the real orders it proves stale,
  by the rule the strategy's feed applies (see
  [Removing stale orders](../market-data.md#removing-stale-orders-in-order-by-order-sources)):
  - A trade at P removes real bids above P and real asks below P.
  - An order left resting at P removes real orders on the other side that
    cross it.
  - Without this, a stale order a book snapshot carried would stay in the
    simulator's book after the feed dropped it, rejecting every post-only
    order that crosses it.

## Passive Fills

Passive simulated orders fill from source trades in two ways. On a level venue
a book message can fill them too, except on PENDLELOB; see
[Level Venues](level-venues.md#book-messages-that-cross-our-orders).

### Trade-throughs

A trade at a worse price for the taker than our resting order fills us — the
taker would have matched our better price first:

- A sell fills when a buy trade prints above its price.
- A buy fills when a sell trade prints below its price.

Rules:

- **At our limit price.**
- **Best price first, up to the trade's quantity.** Crossed simulated orders
  fill best price first, in simulator sequence within a price. The taker would
  have met our better price first, but only for the size it traded; filling
  the whole order on a small print would invent volume.
- **One budget for our orders.** What a print spends on our orders above its
  price is not there for ours at its price, so no print fills more of ours
  than it traded.
- **The real book still follows the feed.** The queue walk at the trade's own
  price starts from the whole trade quantity, so the real order the trade
  names gives up as much as it would with no order of ours above it. A
  simulated order ahead of that real order still absorbs part of the trade
  first, as in the [corner case](#same-price-corner-case).

### Same-price trades

A trade at our price fills our order only when queue position says it reached
it.

- **Order-identified trades** (such as Kuru, KURU2, and Crystal maker-fill
  events, which name the specific resting order that was hit): the simulator
  walks a synthetic queue of:
  1. simulated front-of-level orders.
  2. each real source order.
  3. simulated orders attached behind each real source order.

  The trade consumes queue size until it reaches the source order it names.
  Simulated orders before that order eat the trade and fill; real orders
  before it consume size without filling ours. The walk stops once the named
  order consumes the rest.
- **Generic trades** that name no resting order fill only simulated
  front-of-level orders: without the order ID, the simulator cannot tell which
  deeper positions were reached.

### Same-Price Corner Case

The source feed has three sell orders at one price, and we submit two
simulated sells, `O1 = 2` in front of `A` and `O2 = 2` in front of `B`
(resting before `A` and `B` arrived):

```text
source:     A = 3, B = 2, C = 4
simulator:  O1 = 2, A = 3, O2 = 2, B = 2, C = 4
```

| Packet | Source event | Result |
| --- | --- | --- |
| 1 | Buy trade of `2` against `A` | `O1` eats it and fills for `2`. The source now has `A = 1`, but inside the simulator `A` stays `3`, since `O1` absorbed the trade. |
| 2 | `B` canceled | `O2` reanchors behind `A`. Source: `A = 1, C = 4`. Simulator: `A = 3, O2 = 2, C = 4`. |
| 3 | Trades totaling `4` against `A` and `C` | The simulator consumes `A = 3`; `O2` eats the next `1` and fills for `1`, leaving `1` resting. |

## Crossing Submissions

An accepted simulated limit order that crosses real liquidity matches the
opposite-side real book at once:

- A buy crosses asks at or below its limit; a sell crosses bids at or above
  it.
- **At the resting real order's price**, not the submitted limit.
- **Price-time priority** across real levels, then real orders.
- **Taken liquidity stays taken.** The simulator tracks how much each real
  source order lost to our aggressive orders and subtracts it from later
  updates and snapshots, so it cannot reappear. The total is capped at that
  order's remaining source size.

On a level venue, crossing uses the levels, and on PENDLELOB a limit order
that crosses rests instead; see
[Level Venues](level-venues.md#crossing-and-post-only).

## IOC Submissions

IOC orders use the same crossing model:

- Any size crossing visible real liquidity fills at once, at the resting real
  order's price.
- The unfilled remainder gets an `Expired` event and leaves simulated state,
  so IOCs never rest.

## Logs

Strategy simulation writes post-trade files:

  - `actions.csv`: strategy actions, including `position_instr` at the action
    timestamp.
  - `responses.csv`: acceptances, rejections, cancel acceptances and
    rejections, and expirations. A modify is answered by the old order's
    cancel response and the new order's accept or reject. Rejection rows
    carry a `response_detail` ID.
  - `fills.csv`: fills, with the same columns as `responses.csv`.
  - Each is written only when the simulation output names it.
- **Python:** `StrategySimulation` sets those paths and returns the parsed
  simulator summary JSON. Batch simulation gives each case its own simulator;
  see [Batch And Multi-Instrument Simulation](../execution-and-simulator-semantics.md#batch-and-multi-instrument-simulation).

Simulator rejection reason IDs:

- `duplicate_simulated_order`
- `post_only_would_cross_resting_liquidity`
- `post_only_would_cross_simulated_liquidity`
- `price_out_of_range`: a resting PENDLELOB order priced outside `(0, 1)`,
  which no implied rate can give.
- `passive_order_unsupported`: a resting or post-only order on the PENDLE
  AMM, which takes only IOC swaps.
- `unknown_simulated_order`
- `order already filled`: a cancel of an order that has already fully
  filled, as a live venue refuses it.
- `replaced order already left the book`: a modify whose parent order had
  already left the book.

## Current Assumptions

- **One executable instrument per simulator.** Strategy simulation wraps one
  per instrument in `MultiInstrumentOrderBookExchangeSimulator`. Instruments do
  not share liquidity, except the `PT` and `YT` of a PENDLELOB market, which
  [show the same orders](level-venues.md#pendle-lob-apy-keyed-levels).
- **GTC limit and IOC orders only.** Other order shapes, and modifies to
  anything but a GTC limit order, return an `ExecutionError`.
- **Fees, and gas only where `gas` lists the instrument.** A passive fill
  pays the maker fee and any other fill the taker fee, in bps of notional;
  see `fees_bps` and `gas` in the
  [config schema](../../reference/config-schema.md).
- **Simulated orders never match each other.**
- **Exact same-price queueing needs stable source order IDs.** On a level
  venue it is an [estimate](level-venues.md).
