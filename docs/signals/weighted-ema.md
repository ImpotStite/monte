# WeightedEMA

Weight- or quantity-weighted exponential moving average updated whenever an
explicit `clock` signal is valid and nonzero.

Unlike [`VolumeClockedEMA`](volume-clocked-ema.md)—whose decay advances in
proportion to observed volume, making it invariant to whether a trade prints as
one fill or ten small fills—`WeightedEMA` applies a fixed `alpha` decay on every
clock event. That makes `WeightedEMA` flexible for time-clocked or
dynamically weighted inputs (for example, paired with
[`TimeClock`](time-clock.md)), though when clocked by individual trades its
memory decays faster if orders fragment into many small fills.

```text
alpha       = 2.0 / (max(length, 2.0) + 1.0)
num         = alpha * (input * weight) + (1.0 - alpha) * prev_num
den         = alpha * weight           + (1.0 - alpha) * prev_den
weighted_ema = num / den
```

- **Dependencies:** `input`, `weight`, `clock`, `length`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input` | `Signal` | required | Numeric Signal to average |
| `weight` | `Signal` | required | Numeric Signal; must be non-negative when sampled |
| `clock` | `Signal` | required | Numeric Signal; updates occur only when `clock` is valid and nonzero |
| `length` | `Signal` | required | Numeric Signal (typically [`Constant`](constant.md)); clamped to `max(length, 2.0)` |

## Behavior And Validity

- Starts invalid until the first valid clocked sample with positive accumulated
  weight.
- Updates only when `clock` is valid and nonzero.
- Maintains exponentially decayed `input * weight` and decayed `weight` using
  the same `alpha = 2.0 / (max(length, 2.0) + 1.0)` as [`EMA`](ema.md), and
  emits their ratio.
- A clocked sample with zero weight leaves the value where it is, and older
  samples keep fading relative to later ones.
- Commonly used for size-weighted recent trade price
  (`input=trade_price`, `weight=trade_quantity`).

## Python Usage

```python
from monte.signals import Constant, TradeAttrImpulse, WeightedEMA

trade_price = TradeAttrImpulse("COINBASE.MONUSD", attr="price")
trade_qty = TradeAttrImpulse("COINBASE.MONUSD", attr="quantity")

# Any valid nonzero clock triggers an update, so trade_qty (which resets to 0
# after each packet) serves directly as a per-trade clock.
ew_trade_price = WeightedEMA(
    input=trade_price,
    weight=trade_qty,
    clock=trade_qty,
    length=Constant(40),
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`EventWeightedEMATradePriceFitSignal`](fit-signals.md#eventweightedematradepricefitsignal):
  `price_centered` recipe wrapping `TradeAttrImpulse` and `WeightedEMA`.

## Related Signals

- [`EMA`](ema.md): unweighted exponential moving average on a clock.
- [`VolumeClockedEMA`](volume-clocked-ema.md): decay advances by observed
  volume rather than per-event step count.
