"""Check `xgboost_to_signal` against real exports from several XGBoost releases.

Each `tests/fixtures/xgboost/<version>.json` holds small models exported by that
release and the predictions it made. `generate.py` beside them writes the files.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
import struct
import unittest

from monte.fitting import xgboost_to_signal
from monte.fitting.xgboost import _NEWEST_TESTED_VERSION, _OLDEST_SUPPORTED_VERSION
from monte.signals import Constant, TreeEnsemble

FIXTURES = Path(__file__).resolve().parent / "fixtures/xgboost"


def _f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def _evaluate(ensemble: TreeEnsemble, features: list[float | None]) -> float:
    """Python reference of the Rust `TreeEnsemble` evaluation; `None` is missing."""
    margin = ensemble.base_margin
    for tree in ensemble.trees:
        node = 0
        while tree["left_children"][node] != -1:
            value = features[tree["split_indices"][node]]
            if value is None:
                go_left = tree["default_left"][node]
            else:
                go_left = _f32(value) < _f32(tree["split_conditions"][node])
            node = tree["left_children" if go_left else "right_children"][node]
        margin += _f32(tree["split_conditions"][node])
    if ensemble.link == "logistic":
        return 1.0 / (1.0 + math.exp(-margin))
    return math.exp(margin) if ensemble.link == "exp" else margin


class XgboostExportTests(unittest.TestCase):
    def test_converted_models_match_xgboost_predictions(self) -> None:
        signals = [Constant(0.0), Constant(1.0), Constant(2.0)]
        for path in sorted(FIXTURES.glob("*.json")):
            fixture = json.loads(path.read_text(encoding="utf-8"))
            for name, case in fixture["cases"].items():
                for key, output_margin in (("margins", True), ("predictions", False)):
                    with self.subTest(xgboost=path.stem, case=name, output=key):
                        ensemble = xgboost_to_signal(
                            case["model"],
                            signals,
                            allow_missing=True,
                            prune_unused_features=False,
                            output_margin=output_margin,
                        )
                        for row, expected in zip(fixture["features"], case[key], strict=True):
                            actual = _evaluate(ensemble, row)
                            self.assertTrue(
                                math.isclose(actual, expected, rel_tol=2e-6, abs_tol=2e-6),
                                f"{actual} != {expected}",
                            )

    def test_fixtures_cover_the_oldest_and_newest_versions(self) -> None:
        versions = {tuple(map(int, p.stem.split(".")[:2])) for p in FIXTURES.glob("*.json")}
        self.assertEqual(min(versions), _OLDEST_SUPPORTED_VERSION)
        self.assertEqual(max(versions), _NEWEST_TESTED_VERSION)


if __name__ == "__main__":
    unittest.main()
