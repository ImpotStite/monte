# RealizedApy

`RealizedApy` tells you what an asset has actually earned: the growth of an
index over the last hours or days, as an annual percentage yield (APY).

On Pendle, use it next to [`ImpliedApy`](implied-apy.md). Suppose a Principal
Token (`PT`) price implies 10% a year, while the asset earned 8% a year over
the last seven days. The gap is what the market expects beyond the recent
yield. The Signal only reports the rate. What to do with the gap is up to your
strategy.

- **Dependency:** `input`, the index
- **Feed subscription:** inferred from `input` (plus `now_ns` updates)
- **Impulse:** no

## Python usage

The [`PENDLE`](../venues/market-data/pendle.md) feed carries `pyIndex`, what one
`SY` (the wrapped yield-bearing asset) is worth in the accounting asset. Read
it with [`ExternalScalar`](external-scalar.md) under the key `py_index`:

```python
from monte.signals import ExternalScalar, ImpliedApy, Midpoint, RealizedApy

PT = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
EXPIRY_S = 1_801_094_400  # 2027-01-28T00:00:00Z
DAY_S = 86_400

index = ExternalScalar(PT, key="py_index")
realized_7d = RealizedApy(index, window_s=7 * DAY_S)
realized_30d = RealizedApy(index, window_s=30 * DAY_S, min_window_s=2 * DAY_S)

implied = ImpliedApy(Midpoint(PT), expiry_s=EXPIRY_S)
gap = implied - realized_7d
```

The `PT` and `YT` instruments of a market carry the same index. A
[`PENDLELOB`](../venues/market-data/pendle-lob.md) feed does not carry it, so a
limit order strategy reads it from the `PENDLE` instrument of the same market.

If your strategy uses a `PENDLE` feed only for `py_index`, set
[`requires_book: false`](../concepts/strategies/config.md#requires_book) on it.
By default, an AMM pool with no liquidity at startup, or a crossed AMM book,
stops the strategy from quoting even though it never uses that book:

```json
"feed_settings": {
  "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C": { "requires_book": false }
}
```

`input` can be any positive index of what one share is worth, such as a vault's
share price published on an [external feed](../operations/external-feeds.md).

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `input` | Signal | *(required)* | Index whose growth is the yield. |
| `window_s` | float | *(required)* | How far back to measure, in seconds. Positive. |
| `min_window_s` | float or `None` | `None` | Publish once this much history is available, from its first value. Positive and at most `window_s`. `None` waits for the full window. |

## Calculation

```text
start   = the later of (now - window_s) and the first value seen
elapsed = now - start
output  = (index now / index at start) ^ (365 days / elapsed) - 1
```

The index holds its last value until the next one, with no interpolation. The
result is a fraction, so `0.08` means 8% a year, compounded, in the same
365-day years as `ImpliedApy`. It is negative if the index fell.

For example, with a seven-day window:

| Day | Index | Output |
| ---: | ---: | --- |
| 0 | 1.2000 | Invalid |
| 3 | 1.2006 | Invalid |
| 7 | 1.2018 | `(1.2018 / 1.2000) ^ (365 / 7) - 1` = 8.13% |
| 9 | 1.2018 | 8.13%, as the window starts on day 2, still at 1.2000 |
| 10 | 1.2018 | `(1.2018 / 1.2006) ^ (365 / 7) - 1` = 5.35% |
| 14 | 1.2018 | 0%, as the index has not moved for seven days |

## Choosing the window

**Use a window much longer than the time between two rises of the index.** Many
assets move once or a few times a day. In December 2026 on Monad, sUSDe's index
rose once a day and strUSD's every six hours. One strUSD rise of 0.0066%
measured over ten minutes reads as 3,155% a year, then as zero ten minutes
later. Over seven days it is about 10%.

- When the asset pays on a schedule, use a whole number of its periods, such as
  seven days for a daily rise. Otherwise the output jumps as one rise more or
  less falls inside the window.
- On a quiet market the recorder can see a rise up to 15 minutes late. See
  [Seeding and verification](../venues/market-data/pendle.md#verification-against-the-chain).

## Behavior and validity

- Starts invalid, and becomes valid once `min_window_s` have passed since the
  first value of `input`.
- **A live strategy starts without history.** After a restart, a seven-day
  window needs seven days to fill. Set `min_window_s` to get a rate sooner,
  measured over less time. In a simulation or signal sampling, set `init_ns` or
  `init_ts` early enough, over data recorded for the whole window.
- Recomputes when `input` changes and when time passes, so the rate falls back
  to zero if the index stops moving. It schedules no timer: between events the
  output holds.
- Invalid while `input` is invalid, zero or negative, and if the rate overflows.
  The history is kept, and the output recovers with `input`.

## What it does not measure

- **Yield paid separately from the index.** Some assets pay holders in another
  token, on chain or through a rewards program, and `pyIndex` never moves. For
  example, USDat on Monad paid about 3% a year in December 2026 while its index
  stayed at 1, so the output reads zero. Points are not counted either. If you
  know the extra rate, add it in your strategy: `realized_7d + 0.03`.
- **A fall in value of a Pendle asset.** `pyIndex` never goes down: after a loss
  it stays flat until the asset recovers, and the output reads zero.
- **What you earn on a `YT`.** Pendle keeps a share of the interest. See
  [yield in Pendle simulations](../core-workflow/build-a-strategy.md#yield-in-pendle-simulations).

## Related Signals

- [`ImpliedApy`](implied-apy.md): the rate the market price implies until
  maturity.
- [`TimeLag`](time-lag.md): the earlier value itself, for a change that is not
  annualized.
