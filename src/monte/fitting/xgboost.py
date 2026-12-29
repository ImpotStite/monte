from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
import math
from pathlib import Path
import struct
from typing import Any
import warnings

from monte.signals import Signal, TreeEnsemble

_IDENTITY_OBJECTIVES = frozenset(
    {
        "binary:logitraw",
        "reg:squarederror",
        "reg:absoluteerror",
        "reg:pseudohubererror",
        "reg:quantileerror",
        "reg:linear",
    }
)
_LOGISTIC_OBJECTIVES = frozenset({"binary:logistic", "reg:logistic"})
_EXP_OBJECTIVES = frozenset({"reg:gamma", "reg:tweedie", "count:poisson"})

# Older exports omit `num_parallel_tree`, so a forest cannot be sliced by iteration.
_OLDEST_SUPPORTED_VERSION = (1, 6)
# The newest release with an export in `tests/fixtures/xgboost`.
_NEWEST_TESTED_VERSION = (3, 5)

# The release from which XGBoost keeps `base_score` away from the values where
# the objective's log or logit is infinite.
_BASE_SCORE_CLAMPED_SINCE = {
    "binary:logistic": (3, 2),
    "reg:logistic": (3, 2),
    "count:poisson": (3, 5),
    "reg:tweedie": (3, 5),
}


def _f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


_MIN_BASE_SCORE = _f32(1e-6)
_MAX_LOGISTIC_BASE_SCORE = _f32(1.0 - _MIN_BASE_SCORE)


def _parse_json_model(raw: bytes) -> dict[str, Any]:
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            "XGBoost model is not JSON. `save_raw()` and `.ubj` files use a binary format; "
            "pass the Booster itself, or export with `save_model('model.json')` or "
            "`save_raw(raw_format='json')`"
        ) from exc


def _load_xgboost_json(model: Any) -> dict[str, Any]:
    """Load an XGBoost JSON model dict from a Booster, estimator, path, or JSON payload."""
    if isinstance(model, Mapping):
        return dict(model)

    if hasattr(model, "get_booster") and callable(model.get_booster):
        model = model.get_booster()

    if hasattr(model, "save_raw") and callable(model.save_raw):
        return _parse_json_model(bytes(model.save_raw(raw_format="json")))

    if isinstance(model, bytes | bytearray):
        return _parse_json_model(bytes(model))

    if isinstance(model, Path):
        return _parse_json_model(model.read_bytes())

    if isinstance(model, str):
        stripped = model.lstrip()
        if stripped.startswith("{"):
            return json.loads(stripped)
        return _parse_json_model(Path(model).read_bytes())

    raise TypeError(
        "model must be an XGBoost Booster/estimator, JSON dict, JSON bytes/str, or Path"
    )


def _check_version(raw: Any) -> tuple[int, int]:
    """Return the (major, minor) XGBoost release that wrote the export."""
    oldest = ".".join(map(str, _OLDEST_SUPPORTED_VERSION))
    if not isinstance(raw, list) or len(raw) < 2:
        raise ValueError(
            f"XGBoost JSON has no valid 'version' (got {raw!r}); "
            f"export the model with XGBoost {oldest} or newer"
        )
    version = (int(raw[0]), int(raw[1]))
    if version < _OLDEST_SUPPORTED_VERSION:
        raise ValueError(
            f"XGBoost {version[0]}.{version[1]} exports are not supported; "
            f"retrain the model with XGBoost {oldest} or newer"
        )
    if version > _NEWEST_TESTED_VERSION:
        newest = ".".join(map(str, _NEWEST_TESTED_VERSION))
        warnings.warn(
            f"XGBoost {version[0]}.{version[1]} is newer than {newest}, the latest release "
            "tested with xgboost_to_signal; compare the Signal with the model's predictions",
            stacklevel=3,
        )
    return version


def _parse_base_score(raw: Any) -> float:
    """Parse learner_model_param.base_score, a scalar before XGBoost 3.1 and a list since."""
    if isinstance(raw, int | float) and not isinstance(raw, bool):
        value = float(raw)
    elif isinstance(raw, list):
        if len(raw) != 1:
            raise ValueError(
                f"multi-output XGBoost models are not supported (base_score has {len(raw)} entries)"
            )
        value = float(raw[0])
    elif isinstance(raw, str):
        text = raw.strip()
        if text.startswith("["):
            parsed = json.loads(text)
            if not isinstance(parsed, list) or len(parsed) != 1:
                raise ValueError(
                    f"multi-output XGBoost models are not supported (base_score={raw!r})"
                )
            value = float(parsed[0])
        else:
            value = float(text)
    else:
        raise ValueError(f"unsupported base_score value: {raw!r}")

    if not math.isfinite(value):
        raise ValueError(f"base_score must be finite, got {value!r}")
    return value


def _objective_link_and_margin(
    objective_name: str,
    base_score: float,
    *,
    version: tuple[int, int],
    output_margin: bool,
) -> tuple[str, float]:
    if objective_name in _IDENTITY_OBJECTIVES:
        return "identity", base_score
    clamped_since = _BASE_SCORE_CLAMPED_SINCE.get(objective_name)
    is_clamped = clamped_since is not None and version >= clamped_since
    if objective_name in _LOGISTIC_OBJECTIVES:
        if is_clamped and 0.0 <= base_score <= 1.0:
            base_score = min(max(base_score, _MIN_BASE_SCORE), _MAX_LOGISTIC_BASE_SCORE)
        if not (0.0 < base_score < 1.0):
            raise ValueError(
                f"expected base_score in (0, 1) for {objective_name}, got {base_score}"
            )
        # XGBoost works in f32, which shifts the margin noticeably near 1.
        margin = -math.log(_f32(1.0 / _f32(base_score)) - 1.0)
        return ("identity" if output_margin else "logistic"), margin
    if objective_name in _EXP_OBJECTIVES:
        if is_clamped and base_score >= 0.0:
            base_score = max(base_score, _MIN_BASE_SCORE)
        if base_score <= 0.0:
            raise ValueError(
                f"expected positive base_score for {objective_name}, got {base_score}"
            )
        margin = math.log(base_score)
        return ("identity" if output_margin else "exp"), margin
    raise ValueError(f"unsupported XGBoost objective: {objective_name!r}")


def _slice_trees_for_iterations(
    raw_trees: list[Any],
    weight_drop: list[float] | None,
    tree_model: Mapping[str, Any],
    learner: Mapping[str, Any],
    iteration_range: tuple[int, int] | None,
) -> tuple[list[Any], list[float] | None]:
    if iteration_range is None:
        attrs = learner.get("attributes")
        if isinstance(attrs, Mapping) and "best_iteration" in attrs:
            best_iter = int(attrs["best_iteration"])
            if best_iter < 0:
                raise ValueError(f"invalid best_iteration attribute: {best_iter}")
            iteration_range = (0, best_iter + 1)

    if iteration_range is None:
        return raw_trees, weight_drop

    start_iter, end_iter = iteration_range
    if (
        isinstance(start_iter, bool)
        or isinstance(end_iter, bool)
        or not isinstance(start_iter, int)
        or not isinstance(end_iter, int)
        or start_iter < 0
        or end_iter < start_iter
    ):
        raise ValueError(
            f"iteration_range must be a (start, end) tuple with 0 <= start <= end, got {iteration_range!r}"
        )

    indptr = tree_model.get("iteration_indptr")
    if isinstance(indptr, list) and len(indptr) >= 1:
        num_iters = len(indptr) - 1
        if end_iter > num_iters:
            raise ValueError(
                f"iteration_range {iteration_range!r} exceeds model iterations ({num_iters})"
            )
        start_tree = int(indptr[start_iter])
        end_tree = int(indptr[end_iter])
    else:
        gbtree_param = tree_model.get("gbtree_model_param") or {}
        num_parallel = int(gbtree_param.get("num_parallel_tree", 1))
        if num_parallel < 1:
            raise ValueError(f"invalid num_parallel_tree: {num_parallel}")
        start_tree = start_iter * num_parallel
        end_tree = end_iter * num_parallel
        if end_tree > len(raw_trees):
            raise ValueError(
                f"iteration_range {iteration_range!r} exceeds available trees ({len(raw_trees)})"
            )

    sliced_trees = raw_trees[start_tree:end_tree]
    sliced_weights = weight_drop[start_tree:end_tree] if weight_drop is not None else None
    return sliced_trees, sliced_weights


def _resolve_feature_signals(
    feature_signals: Sequence[Signal] | Mapping[str, Signal],
    feature_names: Sequence[str],
    num_feature: int,
    used_indices: Sequence[int],
) -> list[Signal]:
    for idx in used_indices:
        if idx < 0:
            raise ValueError(f"XGBoost model contains negative feature index: {idx}")

    if isinstance(feature_signals, Mapping):
        if feature_names:
            names = list(feature_names)
            oob = [idx for idx in used_indices if idx >= len(names)]
            if oob:
                raise ValueError(
                    f"XGBoost model references feature index {max(oob)}, "
                    f"but learner.feature_names has only {len(names)} entries"
                )
        else:
            max_needed = max(num_feature, (max(used_indices) + 1) if used_indices else 0)
            names = [f"f{i}" for i in range(max_needed)]

        missing = [names[idx] for idx in used_indices if names[idx] not in feature_signals]
        if missing:
            raise KeyError(
                "feature_signals is missing XGBoost features: " + ", ".join(missing)
            )
        resolved = [feature_signals[names[idx]] for idx in used_indices]
    elif isinstance(feature_signals, Sequence) and not isinstance(
        feature_signals, str | bytes | bytearray
    ):
        signal_list = list(feature_signals)
        if used_indices and max(used_indices) >= len(signal_list):
            raise ValueError(
                f"XGBoost model references feature index {max(used_indices)}, "
                f"but only {len(signal_list)} feature_signals were provided"
            )
        resolved = [signal_list[idx] for idx in used_indices]
    else:
        raise TypeError("feature_signals must be a sequence of Signals or a name->Signal mapping")

    for sig in resolved:
        if not isinstance(sig, Signal):
            raise TypeError(
                f"feature_signals entries must be Signal instances, got {type(sig).__name__}"
            )
    return resolved


def xgboost_to_signal(
    model: Any,
    feature_signals: Sequence[Signal] | Mapping[str, Signal],
    *,
    allow_missing: bool = False,
    prune_unused_features: bool = True,
    output_margin: bool = False,
    iteration_range: tuple[int, int] | None = None,
    clock: Signal | None = None,
) -> TreeEnsemble:
    """Convert a fitted XGBoost model into a runtime `TreeEnsemble` Signal.

    Parameters
    ----------
    model:
        An XGBoost `Booster`, scikit-learn estimator (`XGBRegressor` /
        `XGBClassifier`), parsed XGBoost JSON dict, JSON `str`/`bytes`, or
        `Path` to an exported `.json` model file. The export must come from
        XGBoost 1.6 or newer.
    feature_signals:
        Either an ordered sequence of `Signal` objects matching the model's
        feature columns `0..N-1`, or a `dict[str, Signal]` keyed by the
        model's feature names (matching `learner.feature_names`, or `f0`, `f1`,
        ... when unnamed).
    allow_missing:
        When `False` (default), any invalid input signal makes the output
        invalid. When `True`, invalid input signals are treated as missing and
        routed along each node's `default_left` branch.
    prune_unused_features:
        When `True` (default), drop input signals that no tree splits on and
        remap split indices densely, avoiding unnecessary signal subscriptions.
    output_margin:
        When `True`, emit raw margin before the objective's link function
        (matching `booster.predict(..., output_margin=True)`).
    iteration_range:
        Optional half-open `(start, end)` boosting iteration range. When `None`
        (default) and the model has a `best_iteration` from early stopping,
        uses `(0, best_iteration + 1)`. This matches `predict()` on a
        scikit-learn estimator; `Booster.predict()` uses every iteration. Pass
        an explicit range to keep trees added by continued training.
    """
    payload = _load_xgboost_json(model)
    version = _check_version(payload.get("version"))
    learner = payload.get("learner")
    if not isinstance(learner, Mapping):
        raise ValueError("XGBoost JSON is missing 'learner' object")

    model_param = learner.get("learner_model_param") or {}
    num_class = int(model_param.get("num_class", 0))
    num_target = int(model_param.get("num_target", 1))
    num_feature = int(model_param.get("num_feature", 0))
    if num_class > 1 or num_target > 1:
        raise ValueError(
            f"multi-class/multi-target XGBoost models are not supported "
            f"(num_class={num_class}, num_target={num_target})"
        )

    objective = learner.get("objective") or {}
    objective_name = str(objective.get("name", "reg:squarederror"))
    base_score = _parse_base_score(model_param.get("base_score", 0.5))
    link, base_margin = _objective_link_and_margin(
        objective_name, base_score, version=version, output_margin=output_margin
    )

    gb = learner.get("gradient_booster")
    if not isinstance(gb, Mapping):
        raise ValueError("XGBoost JSON is missing 'learner.gradient_booster'")
    gb_name = str(gb.get("name", ""))
    if gb_name not in {"gbtree", "dart"}:
        raise ValueError(
            f"unsupported XGBoost gradient_booster {gb_name!r}; expected 'gbtree' or 'dart'"
        )

    booster = gb.get("gbtree") if gb_name == "dart" else gb
    tree_model = booster.get("model") if isinstance(booster, Mapping) else None
    if not isinstance(tree_model, Mapping):
        raise ValueError("XGBoost JSON is missing 'gradient_booster.model'")
    # Dropout weights sit beside the model up to XGBoost 3.3, and inside it from 3.4.
    raw_weights = gb.get("weight_drop", tree_model.get("weight_drop"))
    if gb_name == "dart" and raw_weights is None:
        raise ValueError("XGBoost 'dart' JSON is missing 'weight_drop'")
    weight_drop = [float(w) for w in raw_weights] if raw_weights is not None else None

    raw_trees = tree_model.get("trees")
    if not isinstance(raw_trees, list):
        raise ValueError("XGBoost JSON is missing tree list")
    if weight_drop is not None and len(weight_drop) != len(raw_trees):
        raise ValueError("DART weight_drop length does not match number of trees")

    raw_trees, weight_drop = _slice_trees_for_iterations(
        raw_trees, weight_drop, tree_model, learner, iteration_range
    )

    parsed_trees: list[dict[str, Any]] = []
    used_feature_set: set[int] = set()

    for tree_idx, raw_tree in enumerate(raw_trees):
        if not isinstance(raw_tree, Mapping):
            raise ValueError(f"tree {tree_idx} must be an object")
        split_types = raw_tree.get("split_type")
        if split_types is not None and any(int(t) != 0 for t in split_types):
            raise ValueError(
                f"tree {tree_idx} uses categorical splits, which are not supported"
            )
        tree_param = raw_tree.get("tree_param") or {}
        if int(tree_param.get("size_leaf_vector", 0)) > 1 or raw_tree.get("leaf_vector"):
            raise ValueError(
                f"tree {tree_idx} uses vector leaves, which are not supported"
            )

        left_children = [int(v) for v in raw_tree["left_children"]]
        right_children = [int(v) for v in raw_tree["right_children"]]
        split_indices = [int(v) for v in raw_tree["split_indices"]]
        split_conditions = [float(v) for v in raw_tree["split_conditions"]]
        default_left = [bool(v) for v in raw_tree["default_left"]]

        scale = weight_drop[tree_idx] if weight_drop is not None else 1.0
        for node_idx, (left, right) in enumerate(
            zip(left_children, right_children, strict=True)
        ):
            if left == -1 and right == -1:
                if scale != 1.0:
                    split_conditions[node_idx] *= scale
            else:
                feat_idx = split_indices[node_idx]
                if feat_idx < 0:
                    raise ValueError(
                        f"tree {tree_idx} node {node_idx} has negative split_index {feat_idx}"
                    )
                used_feature_set.add(feat_idx)

        parsed_trees.append(
            {
                "split_indices": split_indices,
                "split_conditions": split_conditions,
                "left_children": left_children,
                "right_children": right_children,
                "default_left": default_left,
            }
        )

    feature_names = [str(name) for name in (learner.get("feature_names") or [])]
    if prune_unused_features:
        kept_indices = sorted(used_feature_set)
    else:
        min_needed = (max(used_feature_set) + 1) if used_feature_set else 0
        if feature_names:
            total = max(len(feature_names), num_feature, min_needed)
        elif isinstance(feature_signals, Sequence) and not isinstance(
            feature_signals, str | bytes | bytearray
        ):
            total = max(len(feature_signals), num_feature, min_needed)
        else:
            total = max(num_feature, min_needed)
        kept_indices = list(range(total))

    resolved_signals = _resolve_feature_signals(
        feature_signals, feature_names, num_feature, kept_indices
    )
    index_remap = {old_idx: new_idx for new_idx, old_idx in enumerate(kept_indices)}

    for tree in parsed_trees:
        remapped_splits = []
        for idx, (left, right) in enumerate(
            zip(tree["left_children"], tree["right_children"], strict=True)
        ):
            if left == -1 and right == -1:
                remapped_splits.append(0)
            else:
                remapped_splits.append(index_remap[tree["split_indices"][idx]])
        tree["split_indices"] = remapped_splits

    return TreeEnsemble(
        signals=resolved_signals,
        trees=parsed_trees,
        base_margin=base_margin,
        link=link,
        allow_missing=allow_missing,
        clock=clock,
    )
