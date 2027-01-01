"""Unit tests for `TreeEnsemble` and `monte.fitting.xgboost_to_signal`."""

from __future__ import annotations

import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.fitting import load_signal, save_signal, xgboost_to_signal
from monte.signals import Constant, Midpoint, TimeClock, TreeEnsemble, deserialize_signal
from monte.strategy import Quoter, Strategy


def _sample_xgb_json(
    *,
    objective: str = "reg:squarederror",
    base_score: object = "[5E-1]",
    feature_names: list[str] | None = None,
    booster_name: str = "gbtree",
    weight_drop: list[float] | None = None,
    trees: list[dict] | None = None,
    num_class: int = 0,
    num_target: int = 1,
    attributes: dict[str, str] | None = None,
    iteration_indptr: list[int] | None = None,
    num_parallel_tree: int | None = None,
) -> dict:
    if trees is None:
        # References feature 0 and feature 2; feature 1 is unused.
        trees = [
            {
                "split_indices": [0, 0, 2, 0, 0],
                "split_conditions": [0.1, -0.25, 1.5, 0.5, 1.25],
                "left_children": [1, -1, 3, -1, -1],
                "right_children": [2, -1, 4, -1, -1],
                "default_left": [0, 0, 1, 0, 0],
                "split_type": [0, 0, 0, 0, 0],
            },
            {
                "split_indices": [2, 0, 0],
                "split_conditions": [0.0, -0.1, 0.2],
                "left_children": [1, -1, -1],
                "right_children": [2, -1, -1],
                "default_left": [1, 0, 0],
                "split_type": [0, 0, 0],
            },
        ]

    gbtree_model: dict = {"trees": trees}
    if iteration_indptr is not None:
        gbtree_model["iteration_indptr"] = iteration_indptr
    if num_parallel_tree is not None:
        gbtree_model["gbtree_model_param"] = {"num_parallel_tree": str(num_parallel_tree)}

    booster: dict = {"name": booster_name, "model": gbtree_model}
    if booster_name == "dart":
        booster = {
            "name": "dart",
            "gbtree": {"name": "gbtree", "model": gbtree_model},
            "weight_drop": weight_drop if weight_drop is not None else [1.0] * len(trees),
        }

    learner: dict = {
        "feature_names": feature_names if feature_names is not None else ["f_a", "f_unused", "f_c"],
        "learner_model_param": {
            "base_score": base_score,
            "num_class": str(num_class),
            "num_feature": "3",
            "num_target": str(num_target),
        },
        "objective": {"name": objective},
        "gradient_booster": booster,
    }
    if attributes is not None:
        learner["attributes"] = attributes
    return {"learner": learner, "version": [2, 1, 0]}


class FakeBooster:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def save_raw(self, raw_format: str = "json") -> bytearray:
        assert raw_format == "json"
        return bytearray(json.dumps(self._payload).encode("utf-8"))


class FakeEstimator:
    def __init__(self, payload: dict) -> None:
        self._booster = FakeBooster(payload)

    def get_booster(self) -> FakeBooster:
        return self._booster


class XgboostFittingTests(unittest.TestCase):
    def test_clock_round_trips_as_a_dependency(self) -> None:
        clock = TimeClock(0.1)
        sig = xgboost_to_signal(
            _sample_xgb_json(feature_names=[]),
            [Constant(1), Constant(2), Constant(3)],
            clock=clock,
        )
        self.assertIn(clock, sig.dependencies())
        self.assertEqual(sig.to_json()["clock"], clock.id)
        rebuilt = deserialize_signal(sig.id, [s.to_json() for s in sig.closure()])
        self.assertEqual(rebuilt.clock, clock)

    def test_clock_contributes_required_instruments(self) -> None:
        sig = TreeEnsemble(
            signals=[Midpoint("KURU2.MONUSDC")],
            trees=[],
            clock=Midpoint("COINBASE.MONUSD"),
        )
        self.assertEqual(sig.required_instruments, {"KURU2.MONUSDC", "COINBASE.MONUSD"})

    def test_rejects_serialized_clock(self) -> None:
        with self.assertRaisesRegex(TypeError, "clock must be a Signal or None"):
            TreeEnsemble(signals=[], trees=[], clock=TimeClock(0.1).to_json())

    def test_tree_ensemble_rejects_serialized_feature(self) -> None:
        feature = Midpoint("KURU2.MONUSDC")
        with self.assertRaisesRegex(TypeError, r"signals\[1\] must be a Signal"):
            TreeEnsemble(signals=[feature, feature.to_json()], trees=[])

    def test_tree_ensemble_rejects_feature_mapping(self) -> None:
        for signals in ({}, {"feature": Constant(1)}):
            with self.subTest(signals=signals):
                with self.assertRaisesRegex(TypeError, "signals must be a sequence"):
                    TreeEnsemble(signals=signals, trees=[])

    def test_prunes_unused_features_and_remaps_split_indices(self) -> None:
        s_a = Midpoint("KURU2.MONUSDC")
        s_unused = Midpoint("BINANCE.MONUSDTP")
        s_c = Midpoint("COINBASE.MONUSD")

        sig = xgboost_to_signal(
            FakeEstimator(_sample_xgb_json()),
            {"f_a": s_a, "f_unused": s_unused, "f_c": s_c},
        )
        self.assertIsInstance(sig, TreeEnsemble)
        # Unused feature s_unused (BINANCE) was pruned!
        self.assertEqual(sig.signals, [s_a, s_c])
        self.assertEqual(sig.required_instruments, {"KURU2.MONUSDC", "COINBASE.MONUSD"})
        self.assertAlmostEqual(sig.base_margin, 0.5)
        self.assertEqual(sig.link, "identity")
        self.assertFalse(sig.allow_missing)
        # Original feature index 2 remapped to 1.
        self.assertEqual(sig.trees[0]["split_indices"], [0, 0, 1, 0, 0])
        self.assertEqual(sig.trees[0]["default_left"], [False, False, True, False, False])
        self.assertEqual(sig.trees[1]["split_indices"], [1, 0, 0])

    def test_keep_unused_features_and_positional_mapping(self) -> None:
        s0, s1, s2 = Constant(1.0), Constant(2.0), Constant(3.0)
        sig = xgboost_to_signal(
            _sample_xgb_json(feature_names=[]),
            [s0, s1, s2],
            prune_unused_features=False,
            allow_missing=True,
        )
        self.assertEqual(sig.signals, [s0, s1, s2])
        self.assertTrue(sig.allow_missing)
        self.assertEqual(sig.trees[0]["split_indices"], [0, 0, 2, 0, 0])

        # Unnamed dict mapping uses f0, f1, f2.
        sig_named = xgboost_to_signal(
            _sample_xgb_json(feature_names=[]),
            {"f0": s0, "f2": s2},
        )
        self.assertEqual(sig_named.signals, [s0, s2])

    def test_accepts_path_json_str_and_bytes(self) -> None:
        payload = _sample_xgb_json(base_score="2.5E-1")
        features = {"f_a": Constant(1.0), "f_unused": Constant(2.0), "f_c": Constant(3.0)}
        from_dict = xgboost_to_signal(payload, features)
        from_str = xgboost_to_signal(json.dumps(payload), features)
        from_bytes = xgboost_to_signal(json.dumps(payload).encode("utf-8"), features)

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "model.json"
            path.write_text(json.dumps(payload), encoding="utf-8")
            from_path = xgboost_to_signal(path, features)
            from_path_str = xgboost_to_signal(str(path), features)

        for sig in (from_str, from_bytes, from_path, from_path_str):
            self.assertEqual(sig.id, from_dict.id)

    def test_rejects_binary_models_with_export_advice(self) -> None:
        # UBJSON, the binary format `save_raw()` writes by default since XGBoost 2.1.
        ubjson = b"{L\x00\x00\x00\x00\x00\x00\x00\x07learner{\xea\xff"
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "model.ubj"
            path.write_bytes(ubjson)
            for model in (ubjson, path, str(path)):
                with self.subTest(model=type(model).__name__):
                    with self.assertRaisesRegex(ValueError, r"not JSON.*save_model\('model.json'\)"):
                        xgboost_to_signal(model, [])

    def test_checks_the_xgboost_version(self) -> None:
        features = [Constant(1.0), Constant(2.0), Constant(3.0)]
        payload = _sample_xgb_json()
        for version, message in (
            ([1, 5, 2], "XGBoost 1.5 exports are not supported"),
            (None, "no valid 'version'"),
        ):
            with self.subTest(version=version):
                with self.assertRaisesRegex(ValueError, message):
                    xgboost_to_signal({**payload, "version": version}, features)

        with self.assertWarnsRegex(UserWarning, "XGBoost 99.0 is newer than"):
            xgboost_to_signal({**payload, "version": [99, 0, 0]}, features)

    def test_rejects_dart_without_dropout_weights(self) -> None:
        payload = _sample_xgb_json(booster_name="dart")
        del payload["learner"]["gradient_booster"]["weight_drop"]
        with self.assertRaisesRegex(ValueError, "missing 'weight_drop'"):
            xgboost_to_signal(payload, [Constant(1.0), Constant(2.0), Constant(3.0)])

    def test_logistic_exp_logitraw_and_dart_objectives(self) -> None:
        features = {"f_a": Constant(1.0), "f_unused": Constant(2.0), "f_c": Constant(3.0)}

        for obj in ("binary:logistic", "reg:logistic"):
            logistic = xgboost_to_signal(
                _sample_xgb_json(objective=obj, base_score="[0.25]"),
                features,
            )
            self.assertEqual(logistic.link, "logistic")
            self.assertAlmostEqual(logistic.base_margin, math.log(0.25 / 0.75))

        logistic_margin = xgboost_to_signal(
            _sample_xgb_json(objective="binary:logistic", base_score="[0.25]"),
            features,
            output_margin=True,
        )
        self.assertEqual(logistic_margin.link, "identity")
        self.assertAlmostEqual(logistic_margin.base_margin, math.log(0.25 / 0.75))

        for base_score in (0.25, -1.5):
            model = _sample_xgb_json(objective="binary:logitraw", base_score=[base_score])
            for output_margin in (False, True):
                logitraw = xgboost_to_signal(model, features, output_margin=output_margin)
                self.assertEqual(logitraw.link, "identity")
                self.assertEqual(logitraw.base_margin, base_score)

        gamma = xgboost_to_signal(
            _sample_xgb_json(objective="reg:gamma", base_score=2.0),
            features,
        )
        self.assertEqual(gamma.link, "exp")
        self.assertAlmostEqual(gamma.base_margin, math.log(2.0))

        dart = xgboost_to_signal(
            _sample_xgb_json(booster_name="dart", weight_drop=[0.5, 2.0]),
            features,
        )
        # Tree 0 leaves scaled by 0.5; internal thresholds unchanged.
        self.assertEqual(dart.trees[0]["split_conditions"], [0.1, -0.125, 1.5, 0.25, 0.625])
        # Tree 1 leaves scaled by 2.0.
        self.assertEqual(dart.trees[1]["split_conditions"], [0.0, -0.2, 0.4])

    def test_dropout_weights_scale_leaves_in_gbtree_models(self) -> None:
        features = {"f_a": Constant(1.0), "f_unused": Constant(2.0), "f_c": Constant(3.0)}
        for version in ("3.3", "3.4"):
            with self.subTest(xgboost=version):
                payload = _sample_xgb_json()
                booster = payload["learner"]["gradient_booster"]
                weights_owner = booster if version == "3.3" else booster["model"]
                weights_owner["weight_drop"] = [0.5, 2.0]
                sig = xgboost_to_signal(payload, features)
                self.assertEqual(
                    [tree["split_conditions"] for tree in sig.trees],
                    [[0.1, -0.125, 1.5, 0.25, 0.625], [0.0, -0.2, 0.4]],
                )

    def test_early_stopping_best_iteration_and_iteration_range(self) -> None:
        features = {"f_a": Constant(1.0), "f_unused": Constant(2.0), "f_c": Constant(3.0)}
        # Default best_iteration = 0 -> keep only first iteration (tree 0).
        payload = _sample_xgb_json(
            attributes={"best_iteration": "0"},
            iteration_indptr=[0, 1, 2],
        )
        sig = xgboost_to_signal(payload, features)
        self.assertEqual(len(sig.trees), 1)
        self.assertEqual(sig.trees[0]["split_conditions"], [0.1, -0.25, 1.5, 0.5, 1.25])

        # Explicit iteration_range overrides best_iteration.
        sig_all = xgboost_to_signal(payload, features, iteration_range=(0, 2))
        self.assertEqual(len(sig_all.trees), 2)

        # Parallel trees (2 trees per iteration) with DART weight_drop slicing.
        t_const = {
            "split_indices": [0],
            "split_conditions": [1.0],
            "left_children": [-1],
            "right_children": [-1],
            "default_left": [0],
        }
        rf_payload = _sample_xgb_json(
            booster_name="dart",
            trees=[t_const, t_const, t_const, t_const],
            weight_drop=[0.5, 0.25, 10.0, 20.0],
            num_parallel_tree=2,
            attributes={"best_iteration": "0"},
        )
        rf_sig = xgboost_to_signal(rf_payload, features)
        self.assertEqual(len(rf_sig.trees), 2)
        self.assertEqual(rf_sig.signals, [])
        self.assertEqual(rf_sig.required_instruments, set())
        self.assertEqual([t["split_conditions"][0] for t in rf_sig.trees], [0.5, 0.25])

    def test_round_trip_save_deserialize_and_strategy_integration(self) -> None:
        baseline = Midpoint("KURU2.MONUSDC")
        feat_a = Midpoint("COINBASE.MONUSD") - baseline
        feat_c = Constant(1.0)

        for obj, allow_missing in (
            ("reg:squarederror", True),
            ("binary:logistic", False),
            ("reg:gamma", False),
        ):
            model_sig = xgboost_to_signal(
                _sample_xgb_json(objective=obj, base_score="0.25"),
                {"f_a": feat_a, "f_unused": Constant(0.0), "f_c": feat_c},
                allow_missing=allow_missing,
            )
            valuation = baseline + model_sig

            with TemporaryDirectory() as tmp:
                out = Path(tmp) / "valuation.json"
                save_signal(out, valuation)
                reloaded = load_signal(out)
            self.assertEqual(reloaded.id, valuation.id)

            closure = [s.to_json() for s in model_sig.closure()]
            rebuilt = deserialize_signal(model_sig.id, closure)
            self.assertEqual(rebuilt.id, model_sig.id)
            self.assertEqual(rebuilt.link, model_sig.link)
            self.assertEqual(rebuilt.allow_missing, model_sig.allow_missing)
            self.assertAlmostEqual(rebuilt.base_margin, model_sig.base_margin)

        # Strategy config includes TreeEnsemble and infers both feeds.
        model_sig = xgboost_to_signal(
            _sample_xgb_json(),
            {"f_a": feat_a, "f_unused": Midpoint("BINANCE.MONUSDTP"), "f_c": feat_c},
        )
        strategy = Strategy(
            actors=[
                Quoter(
                    instrument="KURU2.MONUSDC",
                    valuation=baseline + model_sig,
                    quantity=100,
                    baseline_edge_bps=5,
                    iterations_widen=50,
                    iterations_max=100,
                    prop_skew_entry=0.1,
                    prop_skew_exit=0.0,
                    prop_maintain=0.1,
                )
            ],
            pnl_mark_signal=baseline,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
            },
        )
        cfg = json.loads(strategy.to_json())
        self.assertIn(model_sig.id, {s["id"] for s in cfg["signals"]})
        # Unused BINANCE feed was pruned and is not subscribed.
        self.assertEqual(
            {f["instrument"] for f in cfg["feeds"]},
            {"KURU2.MONUSDC", "COINBASE.MONUSD"},
        )

    def test_tree_ensemble_validation_and_negative_zero_canonicalization(self) -> None:
        s0 = Constant(1.0)
        t_pos = {
            "split_indices": [0, 0, 0],
            "split_conditions": [0.0, -0.5, 0.5],
            "left_children": [1, -1, -1],
            "right_children": [2, -1, -1],
            "default_left": [True, False, False],
        }
        t_neg = {**t_pos, "split_conditions": [-0.0, -0.5, 0.5]}
        self.assertEqual(TreeEnsemble([s0], [t_pos]).id, TreeEnsemble([s0], [t_neg]).id)

        with self.assertRaisesRegex(ValueError, "cycle"):
            TreeEnsemble(
                [s0],
                [
                    {
                        "split_indices": [0, 0],
                        "split_conditions": [0.0, 0.0],
                        "left_children": [1, 0],
                        "right_children": [1, 0],
                        "default_left": [True, True],
                    }
                ],
            )

        with self.assertRaisesRegex(ValueError, "f32"):
            TreeEnsemble(
                [s0],
                [
                    {
                        "split_indices": [0],
                        "split_conditions": [1e40],
                        "left_children": [-1],
                        "right_children": [-1],
                        "default_left": [False],
                    }
                ],
            )

        with self.assertRaisesRegex(ValueError, "must be an int"):
            TreeEnsemble([s0], [{**t_pos, "split_indices": [True, 0, 0]}])

        with self.assertRaisesRegex(ValueError, "bool or 0/1"):
            TreeEnsemble([s0], [{**t_pos, "default_left": ["false", False, False]}])

        with self.assertRaisesRegex(ValueError, "must be a sequence"):
            TreeEnsemble([s0], [{**t_pos, "split_indices": "000"}])

        with self.assertRaisesRegex(ValueError, "unsupported link"):
            TreeEnsemble([], [], link="softmax")

        with self.assertRaisesRegex(ValueError, "base_margin"):
            TreeEnsemble([], [], base_margin=True)

    def test_rejects_unsupported_models_and_bad_feature_indices(self) -> None:
        features = {"f_a": Constant(1.0), "f_unused": Constant(2.0), "f_c": Constant(3.0)}

        with self.assertRaisesRegex(ValueError, "categorical"):
            payload = _sample_xgb_json()
            payload["learner"]["gradient_booster"]["model"]["trees"][0]["split_type"][0] = 1
            xgboost_to_signal(payload, features)

        with self.assertRaisesRegex(ValueError, "vector leaves"):
            payload = _sample_xgb_json()
            payload["learner"]["gradient_booster"]["model"]["trees"][0]["leaf_vector"] = [0.1, 0.2]
            xgboost_to_signal(payload, features)

        with self.assertRaisesRegex(ValueError, "vector leaves"):
            payload = _sample_xgb_json()
            payload["learner"]["gradient_booster"]["model"]["trees"][0]["tree_param"] = {
                "size_leaf_vector": "2"
            }
            xgboost_to_signal(payload, features)

        # XGBoost 2.1 writes size_leaf_vector="1" for scalar regression trees without leaf_vector.
        scalar_v21 = _sample_xgb_json()
        scalar_v21["learner"]["gradient_booster"]["model"]["trees"][0]["tree_param"] = {
            "size_leaf_vector": "1"
        }
        self.assertEqual(
            xgboost_to_signal(scalar_v21, features),
            xgboost_to_signal(_sample_xgb_json(), features),
        )

        with self.assertRaisesRegex(ValueError, "gradient_booster"):
            xgboost_to_signal(_sample_xgb_json(booster_name="gblinear"), features)

        with self.assertRaisesRegex(ValueError, "multi-class/multi-target"):
            xgboost_to_signal(_sample_xgb_json(num_class=3), features)

        with self.assertRaisesRegex(ValueError, "unsupported XGBoost objective"):
            xgboost_to_signal(_sample_xgb_json(objective="multi:softprob"), features)

        with self.assertRaisesRegex(ValueError, "negative split_index"):
            payload = _sample_xgb_json()
            payload["learner"]["gradient_booster"]["model"]["trees"][0]["split_indices"][0] = -1
            xgboost_to_signal(payload, features)

        with self.assertRaisesRegex(ValueError, "only 2 feature_signals"):
            xgboost_to_signal(
                _sample_xgb_json(feature_names=[]),
                [Constant(1.0), Constant(2.0)],
                prune_unused_features=False,
            )

        with self.assertRaisesRegex(ValueError, "feature_names has only 2 entries"):
            xgboost_to_signal(
                _sample_xgb_json(feature_names=["f_a", "f_unused"]),
                features,
            )

        with self.assertRaises(KeyError):
            xgboost_to_signal(_sample_xgb_json(), {"f_a": Constant(1.0)})


if __name__ == "__main__":
    unittest.main()
