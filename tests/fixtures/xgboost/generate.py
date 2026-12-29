"""Export small models and their predictions from the installed XGBoost release.

`tests/test_xgboost_exports.py` checks that `xgboost_to_signal` reproduces these
predictions. When XGBoost publishes a new minor release, run this from the
repository root to write a fixture for it, then raise `_NEWEST_TESTED_VERSION`
in `src/monte/fitting/xgboost.py`:

    python3 -m venv /tmp/xgb
    /tmp/xgb/bin/pip install xgboost==3.5.0
    /tmp/xgb/bin/python tests/fixtures/xgboost/generate.py

XGBoost releases before 2.0 also need `numpy<2`.

If `gbtree_dropout` fails on a new release, check whether its exports moved
`weight_drop` before raising `_NEWEST_TESTED_VERSION`. The converter cannot tell
missing dropout weights from a model trained without dropout.
"""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import xgboost as xgb

ROWS = 200
CHECKED_ROWS = 12

rng = np.random.RandomState(7)
X = rng.randn(ROWS, 3).astype(np.float32)
X[rng.rand(ROWS, 3) < 0.15] = np.nan
FILLED = np.nan_to_num(X)
TARGET = FILLED[:, 0] + 0.7 * (FILLED[:, 1] > 0) * FILLED[:, 2] + 0.4
BINARY = (TARGET > 0).astype(float)
NOISE = rng.randn(ROWS)

DART = {"booster": "dart", "rate_drop": 0.5, "skip_drop": 0.0}
CASES = {
    "squared_error": ({}, TARGET),
    "logistic": ({"objective": "binary:logistic"}, BINARY),
    "logitraw_negative_base_score": ({"objective": "binary:logitraw", "base_score": -1.5}, BINARY),
    "gamma": ({"objective": "reg:gamma"}, np.exp(TARGET / 2)),
    "dart": (DART, TARGET),
    "gbtree_dropout": ({"rate_drop": 0.5, "skip_drop": 0.0}, TARGET),
    "dart_without_drops": ({"booster": "dart"}, TARGET),
    "forest": ({"num_parallel_tree": 3, "subsample": 0.6}, TARGET),
    "forest_early_stopping": ({"num_parallel_tree": 2, "subsample": 0.6, "eta": 0.9}, NOISE),
    "logistic_tiny_base_score": ({"objective": "binary:logistic", "base_score": 1e-7}, BINARY),
    "logistic_all_zero_labels": ({"objective": "binary:logistic"}, np.zeros(ROWS)),
    "logistic_all_one_labels": ({"objective": "binary:logistic"}, np.ones(ROWS)),
    "poisson_tiny_base_score": ({"objective": "count:poisson", "base_score": 1e-7}, BINARY),
    "poisson_all_zero_labels": ({"objective": "count:poisson"}, np.zeros(ROWS)),
    "tweedie_tiny_base_score": ({"objective": "reg:tweedie", "base_score": 1e-7}, BINARY),
    "gamma_tiny_base_score": ({"objective": "reg:gamma", "base_score": 1e-7}, np.exp(TARGET / 2)),
}


def export_case(name: str, params: dict, label: np.ndarray, tmp: Path) -> dict | None:
    params = {"max_depth": 2, "seed": 1, "nthread": 1, **params}
    if name == "forest_early_stopping":
        half = ROWS // 2
        booster = xgb.train(
            params,
            xgb.DMatrix(X[:half], label=label[:half]),
            10,
            evals=[(xgb.DMatrix(X[half:], label=label[half:]), "validation")],
            early_stopping_rounds=3,
            verbose_eval=False,
        )
        iteration_range = (0, booster.best_iteration + 1)
    else:
        try:
            booster = xgb.train(params, xgb.DMatrix(X, label=label), 3)
        except xgb.core.XGBoostError as exc:
            # Some releases refuse to train on labels that are all 0 or all 1.
            if "base_score" not in str(exc):
                raise
            return None
        iteration_range = (0, 0)

    rows = xgb.DMatrix(X[:CHECKED_ROWS])
    margins = booster.predict(rows, output_margin=True, iteration_range=iteration_range)
    if not np.isfinite(margins).all():
        # Before the base score was limited, all-zero labels gave log(0).
        return None
    predictions = booster.predict(rows, iteration_range=iteration_range)
    path = tmp / "model.json"
    booster.save_model(str(path))
    return {
        "model": json.loads(path.read_text(encoding="utf-8")),
        "margins": [float(v) for v in margins],
        "predictions": [float(v) for v in predictions],
    }


def main() -> None:
    cases = {}
    with TemporaryDirectory() as tmp:
        for name, (params, label) in CASES.items():
            case = export_case(name, params, label, Path(tmp))
            if case is None:
                print(f"skipped {name}: this release cannot train or predict with it")
            else:
                cases[name] = case
    fixture = {
        "features": [[None if np.isnan(v) else float(v) for v in row] for row in X[:CHECKED_ROWS]],
        "cases": cases,
    }
    output = Path(__file__).with_name(f"{xgb.__version__}.json")
    lines = [f'"features": {json.dumps(fixture["features"])}']
    body = ",\n".join(f"{json.dumps(k)}: {json.dumps(v, separators=(',', ':'))}" for k, v in cases.items())
    lines.append(f'"cases": {{\n{body}\n}}')
    output.write_text("{\n" + ",\n".join(lines) + "\n}\n", encoding="utf-8")
    print(f"wrote {output}")


if __name__ == "__main__":
    main()
