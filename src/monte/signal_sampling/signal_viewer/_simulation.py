from __future__ import annotations

from bisect import bisect_left
from collections.abc import Callable, Collection, Mapping, Sequence
import csv
import json
from pathlib import Path
from typing import Any

from monte.signals import Signal

from ._signals import _signal_tree, _signal_trees_from_specs
from ._types import JsonObject
from monte.signal_sampling.historical_dispatch import format_timestamp_ns

_SIMULATION_ACTION_REQUIRED_COLUMNS = {"timestamp", "action_type", "instrument"}
_SIMULATION_ACTION_NUMERIC_COLUMNS = {
    "best_ask_price",
    "best_ask_quantity",
    "best_bid_price",
    "best_bid_quantity",
    "fair_value",
    "position_instr",
    "price",
    "quantity",
}
_SIMULATION_ACTION_BOOL_COLUMNS = {"fair_value_is_valid"}
_SIMULATION_FILL_REQUIRED_COLUMNS = {
    "timestamp",
    "internal_order_id",
    "instrument",
    "side",
    "price",
    "quantity",
}
_SIMULATION_FILL_NUMERIC_COLUMNS = {
    "best_ask_price",
    "best_ask_quantity",
    "best_bid_price",
    "best_bid_quantity",
    "fair_value",
    "fee_quote",
    "fill_edge_bps",
    "price",
    "position_instr_after_fill",
    "quantity",
    "remaining_quantity",
}
_SIMULATION_FILL_BOOL_COLUMNS = {"fair_value_is_valid"}
_SIMULATION_FILL_RESPONSE_TYPES = {"", "fill"}


def _annotate_viewer_trace(
    trace_path: Path,
    signals: Sequence[Signal],
    *,
    actions_csv: str | Path | None = None,
    responses_csv: str | Path | None = None,
    fills_csv: str | Path | None = None,
    traded_instruments: Sequence[str] = (),
    signal_specs: Sequence[Mapping[str, Any]] = (),
    strategy_source: str | Path | None = None,
) -> None:
    trace = json.loads(trace_path.read_text(encoding="utf-8"))
    trace["top_level_signals"] = [
        {"id": signal.id, "label": signal.readable_str()} for signal in signals
    ]
    trace["signal_tree"] = _merge_signal_trees(
        [_signal_tree(signal) for signal in signals],
        _signal_trees_from_specs(
            [signal.id for signal in signals],
            signal_specs,
            labels=_signal_labels(trace, trace["top_level_signals"]),
        ),
    )
    if strategy_source is not None:
        strategy_source_text = str(strategy_source)
        trace["strategy_source"] = strategy_source_text
        trace["signal_tree_strategy_source"] = strategy_source_text
    trace["traded_instruments"] = list(dict.fromkeys(str(item) for item in traded_instruments))
    trace["simulation_actions"] = []
    trace["simulation_responses"] = []
    trace["simulation_fills"] = []
    action_path = Path(actions_csv) if actions_csv is not None else None
    if action_path is not None:
        actions = _simulation_actions_from_csv(action_path)
        _attach_simulation_records_to_trace(trace, actions)
        trace["simulation_actions_source"] = str(action_path)
        trace["simulation_actions"] = actions
    responses_path, fills_path = _simulation_response_paths(
        responses_csv, fills_csv, action_path
    )
    if responses_path is not None:
        responses = _simulation_responses_from_csv(responses_path)
        _attach_simulation_records_to_trace(trace, responses)
        trace["simulation_responses_source"] = str(responses_path)
        trace["simulation_responses"] = responses
    if fills_path is not None:
        fills = _simulation_fills_from_csv(fills_path)
        _attach_simulation_records_to_trace(trace, fills)
        trace["simulation_fills_source"] = str(fills_path)
        trace["simulation_fills"] = fills
    trace_path.write_text(f"{json.dumps(trace, indent=2)}\n", encoding="utf-8")


def _enrich_viewer_trace_signal_tree_from_strategy(trace_path: Path) -> bool:
    trace = json.loads(trace_path.read_text(encoding="utf-8"))
    strategy_path = _trace_strategy_path(trace, trace_path)
    if strategy_path is None:
        return False
    try:
        strategy = json.loads(strategy_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(strategy, Mapping):
        return False
    signal_specs = _strategy_signal_specs(strategy)
    if not signal_specs:
        return False

    top_level_signals = _trace_top_level_signals(trace) or [
        {"id": signal_id, "label": signal_id}
        for signal_id in _strategy_root_signal_ids(strategy)
    ]
    root_ids = [
        str(item["id"])
        for item in top_level_signals
        if isinstance(item, Mapping) and isinstance(item.get("id"), str)
    ]
    if not root_ids:
        return False

    labels = _signal_labels(trace, top_level_signals)
    signal_trees = _signal_trees_from_specs(root_ids, signal_specs, labels=labels)
    if not signal_trees:
        return False

    changed = False
    if trace.get("top_level_signals") != top_level_signals:
        trace["top_level_signals"] = top_level_signals
        changed = True
    if trace.get("signal_tree") != signal_trees:
        trace["signal_tree"] = signal_trees
        changed = True
    if trace.get("signal_tree_strategy_source") != str(strategy_path):
        trace["signal_tree_strategy_source"] = str(strategy_path)
        changed = True

    if changed:
        trace_path.write_text(f"{json.dumps(trace, indent=2)}\n", encoding="utf-8")
    return changed


def _merge_signal_trees(
    primary_trees: Sequence[JsonObject],
    fallback_trees: Sequence[JsonObject],
) -> list[JsonObject]:
    fallback_by_id = {
        tree.get("id"): tree
        for tree in fallback_trees
        if isinstance(tree.get("id"), str)
    }
    merged: list[JsonObject] = []
    for tree in primary_trees:
        children = tree.get("children")
        if isinstance(children, list) and children:
            merged.append(tree)
            continue
        fallback = fallback_by_id.get(tree.get("id"))
        if fallback is not None and fallback.get("children"):
            merged.append(fallback)
        else:
            merged.append(tree)
    return merged


def _signal_labels(
    trace: Mapping[str, Any],
    top_level_signals: Sequence[Mapping[str, Any]] = (),
) -> dict[str, str]:
    labels: dict[str, str] = {}
    signals = trace.get("signals")
    if isinstance(signals, Sequence) and not isinstance(signals, str | bytes | bytearray):
        for signal in signals:
            if not isinstance(signal, Mapping):
                continue
            signal_id = signal.get("id")
            label = signal.get("label")
            if isinstance(signal_id, str) and isinstance(label, str):
                labels[signal_id] = label
    for signal in top_level_signals:
        signal_id = signal.get("id")
        label = signal.get("label")
        if isinstance(signal_id, str) and isinstance(label, str):
            labels[signal_id] = label
    return labels


def _trace_top_level_signals(trace: Mapping[str, Any]) -> list[JsonObject]:
    top_level = trace.get("top_level_signals")
    if not isinstance(top_level, list):
        return []
    normalized: list[JsonObject] = []
    for item in top_level:
        if not isinstance(item, Mapping):
            continue
        signal_id = item.get("id")
        if not isinstance(signal_id, str):
            continue
        label = item.get("label")
        normalized.append(
            {
                "id": signal_id,
                "label": label if isinstance(label, str) else signal_id,
            }
        )
    return normalized


def _strategy_signal_specs(strategy: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    signals = strategy.get("signals") or strategy.get("signal_specs")
    if not isinstance(signals, Sequence) or isinstance(signals, str | bytes | bytearray):
        return []
    return [signal for signal in signals if isinstance(signal, Mapping)]


def _strategy_root_signal_ids(strategy: Mapping[str, Any]) -> list[str]:
    roots: list[str] = []
    # Strategy files written before the glossary rename say `pnl_valuation`.
    for key in ("valuation_id", "valuation_signal_id", "pnl_mark_signal_id", "pnl_mark_signal", "pnl_valuation"):
        value = strategy.get(key)
        if isinstance(value, str):
            roots.append(value)
    actors = strategy.get("actors")
    if isinstance(actors, Sequence) and not isinstance(actors, str | bytes | bytearray):
        for actor in actors:
            if not isinstance(actor, Mapping):
                continue
            valuation = actor.get("valuation")
            if isinstance(valuation, str):
                roots.append(valuation)
    return list(dict.fromkeys(roots))


def _trace_strategy_path(trace: Mapping[str, Any], trace_path: Path) -> Path | None:
    base_dir = trace_path.parent
    for key in ("strategy_source", "strategy_path"):
        path = _path_from_trace_value(trace.get(key), base_dir)
        if path is not None and path.is_file():
            return path

    for source_path in _trace_simulation_source_paths(trace, base_dir):
        sibling_strategy = source_path.with_name("strategy.json")
        if sibling_strategy.is_file():
            return sibling_strategy
        sibling_simulation = source_path.with_name("simulation.json")
        strategy_path = _strategy_path_from_simulation_config(sibling_simulation)
        if strategy_path is not None:
            return strategy_path

    local_strategy = trace_path.with_name("strategy.json")
    return local_strategy if local_strategy.is_file() else None


def _trace_simulation_source_paths(
    trace: Mapping[str, Any],
    base_dir: Path,
) -> list[Path]:
    paths: list[Path] = []
    for key in (
        "simulation_actions_source",
        "simulation_responses_source",
        "simulation_fills_source",
    ):
        path = _path_from_trace_value(trace.get(key), base_dir)
        if path is not None:
            paths.append(path)
    return paths


def _path_from_trace_value(value: Any, base_dir: Path) -> Path | None:
    if not isinstance(value, str) or not value:
        return None
    path = Path(value)
    return path if path.is_absolute() else base_dir / path


def _strategy_path_from_simulation_config(simulation_path: Path) -> Path | None:
    if not simulation_path.is_file():
        return None
    try:
        simulation = json.loads(simulation_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(simulation, Mapping):
        return None
    strategy_value = simulation.get("strategy_path")
    if not isinstance(strategy_value, str) or not strategy_value:
        return None
    strategy_path = Path(strategy_value)
    if not strategy_path.is_absolute():
        strategy_path = simulation_path.parent / strategy_path
    return strategy_path if strategy_path.is_file() else None


def _simulation_response_paths(
    responses_csv: str | Path | None,
    fills_csv: str | Path | None,
    actions_csv: Path | None,
) -> tuple[Path | None, Path | None]:
    """The files to read responses and fills from.

    A simulation writes fills to ``fills.csv`` and every other response to
    ``responses.csv``; one from before it did has both in ``responses.csv``.
    Files named here are the only ones read, so a file a run did not ask for,
    perhaps a stale one from an earlier run in the same directory, is not
    mistaken for its own. Responses come from ``responses_csv``, else from
    ``fills_csv`` in case it is such an older file (a ``fills.csv`` holds
    none). Only when neither is named are both found beside ``actions_csv``.
    """
    fills = Path(fills_csv) if fills_csv is not None else None
    if responses_csv is not None:
        return Path(responses_csv), fills
    if fills is not None:
        return fills, fills
    if actions_csv is None:
        return None, None
    responses_sibling = actions_csv.with_name("responses.csv")
    return (
        responses_sibling if responses_sibling.is_file() else None,
        _sibling_fills_csv(actions_csv),
    )


def _sibling_fills_csv(actions_csv: Path) -> Path | None:
    """The fills beside ``actions_csv``: a simulation writes them to
    ``fills.csv``; one from before it did has them as ``fill`` rows in
    ``responses.csv``."""
    for name in ("fills.csv", "responses.csv"):
        sibling = actions_csv.with_name(name)
        if sibling.is_file():
            return sibling
    return None


def _simulation_actions_from_csv(path: Path) -> list[JsonObject]:
    return _read_simulation_csv(
        path,
        label="actions",
        required=_SIMULATION_ACTION_REQUIRED_COLUMNS,
        numeric=_SIMULATION_ACTION_NUMERIC_COLUMNS,
        bools=_SIMULATION_ACTION_BOOL_COLUMNS,
    )


def _simulation_fills_from_csv(path: Path) -> list[JsonObject]:
    return _read_simulation_csv(
        path,
        label="fills",
        required=_SIMULATION_FILL_REQUIRED_COLUMNS,
        numeric=_SIMULATION_FILL_NUMERIC_COLUMNS,
        bools=_SIMULATION_FILL_BOOL_COLUMNS,
        keep_response_type=lambda response_type: response_type
        in _SIMULATION_FILL_RESPONSE_TYPES,
    )


def _simulation_responses_from_csv(path: Path) -> list[JsonObject]:
    return _read_simulation_csv(
        path,
        label="responses",
        required=_SIMULATION_FILL_REQUIRED_COLUMNS,
        numeric=_SIMULATION_FILL_NUMERIC_COLUMNS,
        bools=_SIMULATION_FILL_BOOL_COLUMNS,
        keep_response_type=lambda response_type: response_type
        not in _SIMULATION_FILL_RESPONSE_TYPES,
        requires_response_type_column=True,
    )


def _read_simulation_csv(
    path: Path,
    *,
    label: str,
    required: Collection[str],
    numeric: Collection[str],
    bools: Collection[str],
    keep_response_type: Callable[[str], bool] | None = None,
    requires_response_type_column: bool = False,
) -> list[JsonObject]:
    """Read one simulation CSV into records, skipping blank rows and, when
    `keep_response_type` is given, rows whose `response_type` it rejects.

    With `requires_response_type_column`, a CSV without that column has no
    records rather than being an error."""
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        fieldnames = set(reader.fieldnames or [])
        if requires_response_type_column and "response_type" not in fieldnames:
            return []
        missing = sorted(set(required) - fieldnames)
        if missing:
            missing_text = ", ".join(missing)
            raise ValueError(f"simulation {label} CSV missing columns: {missing_text}")

        records: list[JsonObject] = []
        for row_number, row in enumerate(reader, start=2):
            if not any(
                (value or "").strip()
                for value in row.values()
                if value is not None
            ):
                continue
            if keep_response_type is not None and not keep_response_type(
                (row.get("response_type") or "").strip()
            ):
                continue
            timestamp_ns = _parse_simulation_action_timestamp(
                row.get("timestamp"),
                path=path,
                row_number=row_number,
            )
            record: JsonObject = {
                "record_index": len(records),
                "timestamp_ns": timestamp_ns,
                "timestamp": format_timestamp_ns(timestamp_ns),
            }
            for column, raw_value in row.items():
                if column is None or column == "timestamp":
                    continue
                record[column] = _parse_simulation_value(
                    column,
                    raw_value,
                    numeric=numeric,
                    bools=bools,
                    path=path,
                    row_number=row_number,
                )
            records.append(record)
    return records


def _parse_simulation_action_timestamp(
    raw_value: str | None,
    *,
    path: Path,
    row_number: int,
) -> int:
    raw = (raw_value or "").strip()
    if not raw:
        raise ValueError(f"{path}:{row_number}: simulation action timestamp is required")
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(
            f"{path}:{row_number}: invalid simulation action timestamp {raw!r}"
        ) from exc


def _parse_simulation_value(
    column: str,
    raw_value: str | None,
    *,
    numeric: Collection[str],
    bools: Collection[str],
    path: Path,
    row_number: int,
) -> str | int | float | bool | None:
    raw = (raw_value or "").strip()
    if raw == "":
        return None
    if column in numeric:
        try:
            return float(raw)
        except ValueError as exc:
            raise ValueError(
                f"{path}:{row_number}: invalid {column} value {raw!r}"
            ) from exc
    if column in bools:
        lowered = raw.lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False
        raise ValueError(f"{path}:{row_number}: invalid {column} value {raw!r}")
    return raw


def _attach_simulation_records_to_trace(
    trace: JsonObject,
    records: list[JsonObject],
) -> None:
    eop_entries = _end_of_packet_entries(trace)
    if not eop_entries:
        for record in records:
            record["frame_index"] = None
            record["packet_index"] = None
        return

    timestamps = [entry[0] for entry in eop_entries]
    start_ns, end_ns = _trace_timestamp_bounds(trace, timestamps)
    for record in records:
        record["frame_index"] = None
        record["packet_index"] = None
        timestamp_ns = record.get("timestamp_ns")
        if not isinstance(timestamp_ns, int):
            continue
        if timestamp_ns < start_ns or timestamp_ns > end_ns:
            continue
        _, frame_index, packet_index = _nearest_eop_entry(
            timestamp_ns,
            eop_entries,
            timestamps,
        )
        record["frame_index"] = frame_index
        record["packet_index"] = packet_index


def _end_of_packet_entries(trace: JsonObject) -> list[tuple[int, int, int | None]]:
    frames = trace.get("frames")
    if not isinstance(frames, list):
        return []
    entries: list[tuple[int, int, int | None]] = []
    for fallback_index, frame in enumerate(frames):
        if not isinstance(frame, dict) or frame.get("kind") != "end_of_packet":
            continue
        timestamp_ns = frame.get("timestamp_ns")
        if not isinstance(timestamp_ns, int):
            continue
        frame_index = frame.get("index")
        if not isinstance(frame_index, int):
            frame_index = fallback_index
        packet_index = frame.get("packet_index")
        entries.append(
            (
                timestamp_ns,
                frame_index,
                packet_index if isinstance(packet_index, int) else None,
            )
        )
    entries.sort(key=lambda entry: entry[0])
    return entries


def _trace_timestamp_bounds(
    trace: JsonObject,
    eop_timestamps: Sequence[int],
) -> tuple[int, int]:
    start_ns = trace.get("start_ns")
    end_ns = trace.get("end_ns")
    start = start_ns if isinstance(start_ns, int) else eop_timestamps[0]
    end = end_ns if isinstance(end_ns, int) else eop_timestamps[-1]
    return start, end


def _nearest_eop_entry(
    timestamp_ns: int,
    entries: Sequence[tuple[int, int, int | None]],
    timestamps: Sequence[int],
) -> tuple[int, int, int | None]:
    position = bisect_left(timestamps, timestamp_ns)
    if position <= 0:
        return entries[0]
    if position >= len(entries):
        return entries[-1]
    before = entries[position - 1]
    after = entries[position]
    return (
        before
        if timestamp_ns - before[0] <= after[0] - timestamp_ns
        else after
    )
