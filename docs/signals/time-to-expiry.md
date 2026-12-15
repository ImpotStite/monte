# TimeToExpiry

Emits the remaining time until a fixed UNIX expiry timestamp, computed in exact
integer nanoseconds (`expiry_ns - now_ns`) before converting to `f64`.

- **Feed subscription:** none (updated by the runtime whenever `now_ns` changes)
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `expiry_s` | integer | *(required)* | Positive UNIX expiry timestamp in seconds. |
| `unit` | string | `"years"` | Output unit: `"years"` (365-day year, `31_536_000` seconds, matching Pendle `MarketMathCore.IMPLIED_RATE_TIME`) or `"seconds"`. |

## Behavior And Validity

- Starts invalid until the first event sets `now_ns`.
- Updates via `on_now_changed` before each packet or clock tick is applied,
  keeping full nanosecond precision without subtracting large epoch floats.
- Becomes **invalid** once `now_ns >= expiry_s * 1_000_000_000` (at or past
  maturity), preventing division by zero in downstream rate formulas.

## Python Usage

```python
from monte.signals import TimeToExpiry

# Years remaining until 2027-01-28T00:00:00Z
tte_years = TimeToExpiry(expiry_s=1_801_094_400)
tte_seconds = TimeToExpiry(expiry_s=1_801_094_400, unit="seconds")
```

## Related Signals

- [`ImpliedApy`](implied-apy.md): converts a zero-coupon PT or YT price Signal
  and `expiry_s` directly into annualized implied APY.
- [`Now`](now.md): current graph timestamp in integer nanoseconds.
