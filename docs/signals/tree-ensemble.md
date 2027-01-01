# TreeEnsemble

Evaluates a gradient-boosted decision tree ensemble — such as an exported
XGBoost (`gbtree` or `dart`) model — over ordered child Signals:

```text
link(base_margin + sum(tree_i(signals)))
```

Each internal node compares its input Signal value (cast to `f32`, matching
XGBoost) with strict `<` against the node's `split_conditions` threshold. Leaf
weights are stored in `f32` and summed into `base_margin` in `f64`.

- **Dependencies:** all Signals listed in `signals`, plus `clock` when supplied
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `signals` | `Sequence[Signal]` | required | Ordered feature Signals matching `split_indices` (`0..len(signals) - 1`). |
| `trees` | `Sequence[Mapping[str, Any]]` | required | Each tree must be acyclic with equal-length arrays `split_indices`, `split_conditions` (finite in `f32`), `left_children`, `right_children`, `default_left` (`>= 1` node; leaves have `left_children[i] == right_children[i] == -1`, internal children must be in `0..n_nodes - 1`). |
| `base_margin` | `int \| float` | `0.0` | Finite offset added in raw margin space before `link`. |
| `link` | `str` | `"identity"` | One of `"identity"`, `"logistic"`, or `"exp"`. |
| `allow_missing` | `bool` | `False` | When `False`, an invalid or non-finite input at evaluation time makes the output invalid. When `True`, invalid or non-finite inputs are treated as missing and follow `default_left`. |
| `clock` | `Signal \| None` | `None` | Pass a Signal instance such as `TimeClock(0.1)`. A clock is active when its value is valid, finite, and nonzero. |

## Behavior And Validity

Without a clock, the ensemble recomputes whenever a feature changes value or
validity, including during after-packet cleanup. It evaluates immediately at
initialization if `signals` is empty or `allow_missing=True` (using the
all-missing path).

With a clock, the ensemble starts invalid, even when `signals` is empty or
`allow_missing=True`. A feature or clock update triggers evaluation only while
the clock is active. While inactive, the ensemble holds both its last value
and its validity, even if a feature becomes invalid. For example, with
`clock=TimeClock(0.1)`, the ensemble evaluates the latest features every 100 ms.

An evaluation produces an invalid output if any feature is invalid or
non-finite with `allow_missing=False`, or if the accumulated margin or final
output after `link(...)` is non-finite.

## Python Usage

Convert a fitted XGBoost model directly with `monte.fitting.xgboost_to_signal`:

```python
from monte.fitting import xgboost_to_signal
from monte.signals import Microprice, Midpoint

baseline = Midpoint("KURU2.MONUSDC")
feature_signals = {
    "kuru_micro_delta": Microprice("KURU2.MONUSDC") - baseline,
    "cb_mid_delta": Midpoint("COINBASE.MONUSD") - baseline,
}

# `model` can be an XGBRegressor, Booster, exported .json Path, or JSON dict.
delta_signal = xgboost_to_signal(model, feature_signals)
valuation = baseline + delta_signal
```

`xgboost_to_signal` options and behavior:

- **`prune_unused_features=True`** (default): drops input Signals never split on
  so the runtime only subscribes to active features.
- **`allow_missing=False`** (default): forwarded to `TreeEnsemble`.
- **`clock=None`** (default): optional clock Signal forwarded to `TreeEnsemble`.
- **`output_margin=False`** (default): when `True`, emits raw margin before the
  objective's link function (matching `booster.predict(..., output_margin=True)`).
- **`iteration_range=None`** (default): if the model stopped early (training
  ended because validation error stopped improving), keeps only the trees up to
  its `best_iteration`. This matches `predict()` on a scikit-learn estimator
  such as `XGBRegressor`. `Booster.predict()` uses every tree instead; to match
  it, pass `iteration_range=(0, booster.num_boosted_rounds())`. Do this too if
  you continued training after early stopping, or the new trees may be dropped.
- **XGBoost versions:** the model must be exported by XGBoost 1.6 or newer.
  Older exports are rejected because they leave out details needed to reproduce
  their predictions. For releases newer than the latest one Monte is
  tested with, conversion works but warns you: compare the Signal with the
  model's own predictions before using it.
- **File format:** use JSON, as in `booster.save_model("model.json")`. XGBoost's
  binary `.ubj` files are not supported.
- **Supported objectives:** `reg:squarederror`, `reg:absoluteerror`,
  `reg:pseudohubererror`, `reg:quantileerror`, `reg:linear`, `binary:logistic`,
  `reg:logistic`, `binary:logitraw`, `reg:gamma`, `reg:tweedie`,
  `count:poisson`.
- **Unsupported:** categorical splits, `gblinear`, multi-class/multi-target
  models, and vector-leaf trees (`multi_output_tree`).

## Related Signals

- [`LinearCombination`](linear-combination.md): weighted linear sum for fitted
  linear models.
- [`Expression`](expression.md): arbitrary formulas and scalar expressions.
- [`Cond`](cond.md): gate a `TreeEnsemble` with validity semantics (for example,
  pausing when a spread filter fails).
