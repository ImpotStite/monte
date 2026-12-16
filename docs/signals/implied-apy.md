# ImpliedApy

Converts any zero-coupon Principal Token (`PT`) or Yield Token (`YT`) price
Signal quoted in `accountingAsset` into an annualized implied APY using the
exact Pendle V2 `MarketMathCore` formula.

- **Feed subscription:** inferred from `input` (plus `now_ns` updates)
- **Impulse:** no (recomputes during after-packet cleanup when `input` changes,
  so impulse inputs invalidate cleanly after the packet)

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `input` | Signal | *(required)* | Numeric price Signal in `accountingAsset` (for example [`Midpoint`](midpoint.md), [`Microprice`](microprice.md), [`BookField`](book-field.md), or [`PriceForNotional`](price-for-notional.md)). |
| `expiry_s` | integer | *(required)* | Positive UNIX expiry timestamp in seconds. |
| `is_yt_price` | bool | `false` | When `true`, maps `pt_price = 1.0 - input` before computing implied APY. |

## Formula

With `T = (expiry_ns - now_ns) / (365 * 86_400 * 1e9)` and deterministic
`libm` transcendental functions:

```text
pt_price        = 1.0 - input          (if is_yt_price is true, else input)
ln_implied_rate = -libm::log(pt_price) / T
implied_apy     = libm::expm1(ln_implied_rate)
```

Because `ImpliedApy` operates on any upstream price Signal, it works identically
on Pendle AMM books ([`PENDLE`](../venues/market-data/pendle.md)), Pendle limit
order books ([`PENDLELOB`](../venues/market-data/pendle-lob.md)), BBO levels,
depth walks (`PriceForNotional`), and trade prices.

## Behavior And Validity

- Starts invalid until both `now_ns` and `input` are valid.
- Recomputes whenever `now_ns` advances, whenever `input` updates or changes
  validity, and during after-packet cleanup if `input` changes.
- Becomes **invalid** when:
  - `now_ns == 0` or `now_ns >= expiry_s * 1_000_000_000` (at or past expiry),
  - `input` is invalid or non-finite,
  - `pt_price <= 0.0` or `pt_price >= 1.0`, or
  - `implied_apy` overflows `f64`.

## Python Usage

```python
from monte.signals import BookField, ImpliedApy, Midpoint, PriceForNotional

PT = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
YT = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
EXPIRY_S = 1_801_094_400  # 2027-01-28T00:00:00Z

pt_mid_apy = ImpliedApy(Midpoint(PT), expiry_s=EXPIRY_S)
yt_mid_apy = ImpliedApy(Midpoint(YT), expiry_s=EXPIRY_S, is_yt_price=True)
pt_100k_bid_apy = ImpliedApy(PriceForNotional(PT, 100_000, "bid"), expiry_s=EXPIRY_S)
pt_ask_apy = ImpliedApy(BookField(PT, "ask", "price", 0), expiry_s=EXPIRY_S)
```

## Related Signals

- [`TimeToExpiry`](time-to-expiry.md): remaining time to maturity in years or
  seconds.
- [`Midpoint`](midpoint.md), [`Microprice`](microprice.md),
  [`PriceForNotional`](price-for-notional.md): common upstream price inputs.
