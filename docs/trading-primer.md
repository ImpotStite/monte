# Trading & Market-Making Primer

New to quantitative trading? This 5-minute guide translates the trading concepts
used throughout this repository into plain engineering terms, with concrete
numbers.

## Contents

- [1. What Is an Order Book?](#1-what-is-an-order-book)
- [2. Base, Quote, and Position](#2-base-quote-and-position)
- [3. What Is Market Making?](#3-what-is-market-making)
- [4. Fair Value, Edge, and Adverse Selection](#4-fair-value-edge-and-adverse-selection)
- [5. Inventory Risk and Skew](#5-inventory-risk-and-skew)
- [6. How This Repo Maps to Those Concepts](#6-how-this-repo-maps-to-those-concepts)
- [7. Quant Jargon Cheat Sheet](#7-quant-jargon-cheat-sheet)

## 1. What Is an Order Book?

An **order book** (specifically a **CLOB**, or Central Limit Order Book) is two
sorted priority queues for a single market — for example `MON/USDC`:

- **Asks (offers):** people waiting to **sell** MON, sorted lowest price first.
- **Bids:** people waiting to **buy** MON, sorted highest price first.

```text
  ASKS (sellers)
    $1.003   size: 4,000
    $1.002   size: 2,500
    $1.001   size: 1,000   <-- Best Ask (lowest sell price)
  -------------------------   Spread = $0.002 (~20 bps), Midpoint = $1.000
    $0.999   size: 1,500   <-- Best Bid (highest buy price)
    $0.998   size: 3,000
    $0.997   size: 5,000
  BIDS (buyers)
```

- **BBO (Best Bid and Offer):** the top of each side (`$0.999` bid / `$1.001`
  ask).
- **Spread:** the gap between Best Ask and Best Bid (`$0.002`). Traders express
  small relative differences in **basis points (`bps`)**, where
  `1 bps = 0.01% = 0.0001`. Here `$0.002 / $1.000 = 20 bps`.
- **Midpoint:** `(Best Bid + Best Ask) / 2` (`$1.000`).
- **Microprice:** a size-weighted midpoint that leans toward the side with less
  displayed size: `(Best Bid × Ask Size + Best Ask × Bid Size) / (Bid Size + Ask Size)`.
  Weighting each price by the *opposite* side's size means a thin ask next to a
  deep bid pulls the estimate up toward the ask, since the thin side is more
  likely to be consumed next.
- **Maker (passive) vs. Taker (aggressive):**
  - If you submit a **limit order** to buy at `$0.999`, it sits ("rests") on the
    book waiting for someone to trade against it. You are a **maker** (providing
    liquidity).
  - If you submit an **IOC (Immediate-or-Cancel)** order to buy at `$1.001`, it
    immediately matches the resting ask and executes a **trade** (any unfilled
    remainder cancels immediately). You are a **taker** (removing liquidity).
- **Level (L2) vs. Order-by-Order (L3) books:**
  - Centralized exchanges (Binance, Coinbase, OKX, etc.) usually stream **L2**
    books: aggregated total size at each price level.
  - On-chain order books (KURU2, Crystal) emit **L3** events: every
    individual order create, cancel, and fill, so you know your exact **queue
    position** ahead of and behind other orders at the same price.

## 2. Base, Quote, and Position

Every instrument trades one asset (**base**) priced in another (**quote**):

- In `KURU2.MONUSDC`, **MON** is the base asset and **USDC** is the quote asset.
  A price of `1.00` means `1 MON = 1.00 USDC`.
- **Position** is how much base asset your strategy holds:
  - **Long (`+500 MON`):** you bought 500 MON (you profit if MON rises).
  - **Short (`-500 MON`):** you sold 500 MON you didn't hold (you profit if MON
    falls).
  - **Flat (`0 MON`):** zero base exposure.
- **Spot vs. Perpetual (`perp`):**
  - **Spot** markets trade the actual tokens (`BINANCE.MONUSDT`). To sell spot,
    your account must hold the base token.
  - **Perpetual** markets (`BINANCE.MONUSDTP`, `HYPERLIQUID.BTCUSDCP`) are
    margin-backed derivatives with no expiry date; you can go long or short
    easily using collateral.
- **PnL (Profit and Loss)** is tracked in the **quote** currency (e.g. USDC):
  realized cash from fills plus the current marked value (open position valued
  at the current market price).

## 3. What Is Market Making?

A **market maker** continuously posts both a bid (to buy) and an ask (to sell)
around what it thinks the asset is truly worth (**fair value**):

- Suppose fair value is `$1.0000` and you want `5 bps` (`$0.0005`) of profit
  margin (**edge**) on each side:
  - You post a **bid** at `$0.9995`.
  - You post an **ask** at `$1.0005`.
- If one trader sells to your bid at `$0.9995` and another buys from your ask at
  `$1.0005`, you end up **flat** again and pocket `$0.0010` per unit (`10 bps`
  round-trip) minus venue fees. Makers typically pay much lower fees than takers
  — and sometimes earn rebates — which is why passive market making can monetize
  small edges that would not clear a taker fee plus the spread.

## 4. Fair Value, Edge, and Adverse Selection

Why isn't market making trivially profitable? **Adverse selection.**

Suppose MON is trading at `$1.0000` on the venue you are quoting, while price
discovery across deeper reference venues (`Binance`, `Coinbase`) moves to
`$1.0020`. If your strategy is still quoting an ask at `$1.0005`, informed
traders will instantly buy from your stale `$1.0005` ask and immediately be up
`$0.0015` — meaning **you just lost `$0.0015`**.

That is why this framework builds a **valuation Signal** (a fair-value model)
from multiple reference venues:
- By watching cross-venue prices, depth, and trades, your valuation predicts
  where the target market is about to move.
- You cancel or reprice stale resting orders *before* getting picked off, and
  you price your orders around the predicted fair value instead of the stale
  local midpoint.
- **Markout** measures whether your fills were good or adversely selected: it
  compares your fill price to the market price `N` seconds later (for example,
  5 s or 30 s after the fill). Positive markout means the future price is better
  than your fill price (you captured edge or the market moved your way);
  negative markout means you got picked off. In `monte`, markouts use the
  strategy's PnL mark. By default that is the instrument's `Microprice` with
  `exclude_own_orders: true` rather than midpoint,
  because midpoint falsely reads a fill on the thin side of an imbalanced book
  as an instant loss before the market moves.

## 5. Inventory Risk and Skew

Even with a great fair-value model, fills don't arrive symmetrically. If three
sellers hit your bid in a row, you are now **long** inventory — exposed to a
sudden price drop.

To steer back toward **flat**, market makers apply **inventory skew**:
- When **long**, shift both prices down: widen the bid (lower price, further
  from fair value — making buying *less* attractive) and tighten the ask (lower
  price, closer to fair value — making selling *more* attractive).
- When **short**, shift both prices up: tighten the bid and widen the ask.
- Past a hard position limit (`iterations_max`, measured in order multiples:
  `abs(position) / quantity`), stop quoting the side that would increase
  inventory altogether.

## 6. How This Repo Maps to Those Concepts

Think of the codebase as a deterministic event-driven pipeline:

```text
Venue feeds  -->  MarketDataEngine  -->  SignalGraph (DAG)  -->  StrategyEngine
                  (1 order book /        (streaming features     (Actors + risk +
                   instrument)            + fair value)           OrderManager)
```

| Trading concept | In this repo | Where to read next |
| --- | --- | --- |
| Live or historical order book + trades | **`Feed`** (updated by `MarketDataEngine`) | [Market Data](concepts/market-data.md) |
| Streaming feature (midpoint, depth, spread, fair value) | **`Signal`** (a reactive DAG node with `value` + `is_valid`) | [Signals](concepts/signals.md) |
| Market maker posting passive bids/asks | **`Quoter`** Actor | [Actors](concepts/actors/README.md) |
| Opportunistic taker sending IOC orders when mispriced | **`Aggressor`** Actor | [Actors](concepts/actors/README.md) |
| Risk limits, drawdown stop, mode state machine | **`Strategy`** + `PnLMonitor` + `OrderManager` | [Strategies](concepts/strategies/README.md) |
| Offline feature + label extraction for ML/regression | **`signal_sampling`** (Rust binary, driven by Python) | [Quickstart](quickstart.md) |
| Queue-accurate simulation over recorded history | **`strategy_simulation`** (Rust binary, driven by Python) | [Build a Strategy](core-workflow/build-a-strategy.md) |

## 7. Quant Jargon Cheat Sheet

| Term | Plain-English meaning |
| --- | --- |
| **AMM** | Automated Market Maker (e.g. Uniswap v3/v4): liquidity sits in mathematical pools rather than an order book. |
| **Ask / Offer** | A resting order to **sell** at a specified price. |
| **Base / Quote** | In `MON/USDC`, `MON` is base (quantity unit) and `USDC` is quote (price & PnL unit). |
| **Basis** | Persistent price gap between two markets for the same underlying asset (e.g. perpetual vs. spot, or USD vs. USDC). |
| **BBO / Touch** | Best Bid and Offer — the highest bid and lowest ask currently on the book ("at the touch" means at the BBO). |
| **Bid** | A resting order to **buy** at a specified price. |
| **bps (basis point)** | `0.01%` (`1e-4`). `100 bps = 1%`. |
| **CEX** | Centralized exchange (e.g. Binance, Coinbase, OKX), as opposed to an on-chain venue. |
| **CLOB** | Central Limit Order Book — a venue that matches resting bids and asks by price-time priority. |
| **Crossed / Locked book** | **Locked:** `best_bid == best_ask`. **Crossed:** `best_bid > best_ask` (invalid book state on a matching engine, usually indicating stale or missed updates). |
| **Crossing / Trade-through** | An order **crosses** when its price meets or passes the opposite BBO (matching immediately as a taker). A **trade-through** is a trade executing past a resting order's price. |
| **Drawdown** | Current loss from your peak PnL (**High-Water Mark**): `HighWaterMark - CurrentPnL`. |
| **Edge** | Required distance from fair value to trade (e.g. `3 bps` below fair value to buy, `3 bps` above to sell). |
| **Fair value / Valuation** | Your model's estimate of what the asset is worth right now. |
| **Fill** | An executed trade on one of your orders (partial or full). |
| **Flat / Long / Short** | Zero (`0`), positive (`> 0`), or negative (`< 0`) base position. |
| **GTC** | Good-Til-Canceled limit order: rests on the book until filled or explicitly canceled. |
| **Hedge** | A trade that offsets the risk of a position you already hold, such as selling on one venue what you just bought on another. Until it fills, you lose money if the price moves against you. |
| **IOC** | Immediate-or-Cancel order: executes immediately against resting orders on the book; any unfilled part is canceled. |
| **Ladder** | A vertical price-level view of an order book (in UIs like LiveViewer), or a multi-level stack of resting orders placed by a Quoter. |
| **Lookahead** | Future price change (e.g. 2 seconds ahead) recorded during offline sampling as the ML training target. Never available live. |
| **Maker / Passive** | Resting a limit order on the book and waiting to be filled. |
| **Markout** | Post-fill price movement (`signed_side * (future_price - fill_price)`, with `+1` for buy and `-1` for sell), measured against the strategy's PnL mark (by default `Microprice` with `exclude_own_orders: true`) to test whether a fill made or lost money after `N` seconds. |
| **Midpoint** | `(Best Bid + Best Ask) / 2`. |
| **Microprice** | Opposite-size-weighted midpoint at the BBO: `(Best Bid × Ask Size + Best Ask × Bid Size) / (Bid Size + Ask Size)`. |
| **Notional** | Order or trade value in quote currency: `price × quantity` (e.g. `1,000 MON × $1.00 = $1,000` notional). |
| **Post-only** | A limit-order flag requiring the order to rest passively as a maker; the venue rejects it instead of executing if it would immediately cross the spread. |
| **Queue position** | Your place in line among resting orders at the same price level. |
| **Skew** | Shifting bid/ask edges based on inventory to encourage trading back toward flat. |
| **Spread** | `Best Ask - Best Bid` (often expressed in `bps`). |
| **Taker / Aggressive** | Crossing the spread to trade immediately against someone else's resting order. |
| **Tick size** | Minimum allowed price increment on a market (e.g. `$0.0001`). |

---

**Ready to run code?** Head to the [5-Minute Local Quickstart](quickstart.md) to
sample data, fit a fair-value model, and simulate a strategy on your laptop.
