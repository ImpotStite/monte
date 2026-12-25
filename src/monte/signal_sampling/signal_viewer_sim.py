from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
import os
import json
from pathlib import Path
import re
import shutil
import sys
import time
import warnings
from typing import Any, Sequence, TextIO

from monte.market_data.colo import COLO_NAME, DEFAULT_MARKET_DATA_BASE, colo_root
from monte.market_data.venue_names import canonical_instrument_id
from monte.signal_sampling import build_signal_viewer
from monte.signal_sampling.signal_viewer import (
    SignalViewerServer,
    copy_signal_viewer_trace_index,
    serve_signal_viewer_trace,
)
from monte.signal_sampling.signal_viewer._simulation import (
    _SIMULATION_FILL_RESPONSE_TYPES,
    _simulation_response_paths,
)
from monte.fitting import load_signal
from monte.signals import Signal
from monte._hashing import canonical_json_digest, file_sha256
from monte.signal_sampling.historical_dispatch import format_timestamp_ns

JsonObject = dict[str, Any]
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
DEFAULT_CACHE_ROOT = "target/signal-viewer-traces"
DEFAULT_REFERENCE_BOOK_DEPTH = 8
DEFAULT_TRADED_BOOK_DEPTH = 20
DEFAULT_FOCUS_BEFORE = "2s"
DEFAULT_FOCUS_AFTER = "2s"
DEFAULT_EVENT_LIST_LIMIT = 50
_TRACE_CACHE_SCHEMA_VERSION = 3
NS_PER_SECOND = 1_000_000_000
_DURATION_UNITS_NS = {
    "ns": 1,
    "us": 1_000,
    "ms": 1_000_000,
    "s": NS_PER_SECOND,
    "m": 60 * NS_PER_SECOND,
}
_ACTION_LIST_FIELDS = (
    "timestamp_ns",
    "timestamp_iso",
    "internal_order_id",
    "action_type",
    "trigger_type",
    "side",
    "price",
    "quantity",
)
_FILL_LIST_FIELDS = (
    "timestamp_ns",
    "timestamp_iso",
    "internal_order_id",
    "fill_id",
    "transaction_hash",
    "venue_order_id",
    "side",
    "price",
    "quantity",
    "remaining_quantity",
)
_ACTION_ROW_FIELDS = (
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "strategy_mode",
    "action_type",
    "trigger_type",
    "internal_order_id",
    "instrument",
    "side",
    "price",
    "quantity",
    "order_type",
    "time_in_force",
    "position_instr",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
)
_FILL_ROW_FIELDS = (
    "response_type",
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "internal_order_id",
    "venue_order_id",
    "fill_id",
    "transaction_hash",
    "instrument",
    "side",
    "price",
    "quantity",
    "remaining_quantity",
    "fee_quote",
    "position_instr_after_fill",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "fill_edge_bps",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
)


@dataclass(frozen=True)
class SimulationViewerRequest:
    run_dir: Path
    simulation_path: Path
    strategy_path: Path
    signal: Signal
    viewer_instruments: tuple[str, ...]
    traded_instrument: str | None
    start: int | str
    end: int | str
    init: int | str | None
    market_data_root: Path | str | None
    actions_csv: Path | None
    fills_csv: Path | None
    book_depth: int | None
    reference_book_depth: int
    traded_book_depth: int
    binary_path: Path | str | Sequence[Path | str] | None
    additional_traded_instruments: tuple[str, ...] = ()
    responses_csv: Path | None = None
    colo: str | None = None

    @property
    def traded_instruments(self) -> tuple[str, ...]:
        instruments = [
            instrument
            for instrument in (
                self.traded_instrument,
                *self.additional_traded_instruments,
            )
            if instrument is not None and instrument in self.viewer_instruments
        ]
        return tuple(dict.fromkeys(instruments))


def build_simulation_viewer_request(
    simulation: str | Path,
    *,
    repo_root: str | Path | None = None,
    viewer_instruments: Sequence[str] | None = None,
    traded_instrument: str | None = None,
    traded_instruments: Sequence[str] | None = None,
    start: int | str | None = None,
    end: int | str | None = None,
    init: int | str | None = None,
    market_data_root: str | Path | None = None,
    colo: str | None = None,
    actions_csv: str | Path | None = None,
    fills_csv: str | Path | None = None,
    book_depth: int | None = None,
    reference_book_depth: int = DEFAULT_REFERENCE_BOOK_DEPTH,
    traded_book_depth: int = DEFAULT_TRADED_BOOK_DEPTH,
    actor_index: int = 0,
    binary_path: str | Path | Sequence[str | Path] | None = None,
    prefer_prebuilt_binary: bool = True,
) -> SimulationViewerRequest:
    repo = _repo_root(repo_root)
    run_dir = resolve_simulation_run(simulation, repo_root=repo)
    simulation_path = run_dir / "simulation.json"
    payload = _read_json_object(simulation_path)
    output = payload.get("output")
    if output is not None and not isinstance(output, dict):
        raise ValueError(f"{simulation_path} output must be a JSON object")
    output = output or {}

    strategy_path = _resolve_path(
        payload.get("strategy_path", "strategy.json"),
        base_dir=run_dir,
        repo_root=repo,
        prefer_base=True,
    )
    signal = load_signal(strategy_path, actor_index=actor_index)

    if traded_instrument is not None and traded_instruments is not None:
        raise ValueError("pass only one of traded_instrument or traded_instruments")
    inferred_traded = (
        _normalize_instruments(traded_instruments)
        if traded_instruments is not None
        else _normalize_instruments([traded_instrument])
        if traded_instrument is not None
        else _simulator_instruments(payload, simulation_path)
    )
    inferred_viewer_instruments = _viewer_instruments(
        payload.get("instruments"),
        traded_instruments=inferred_traded,
        override=viewer_instruments,
    )

    request_start = _override_or_required(start, payload, "start_ns", simulation_path)
    request_end = _override_or_required(end, payload, "end_ns", simulation_path)
    request_init = init if init is not None else payload.get("init_ns")

    saved_root = _optional_resolved_path(
        payload.get("market_data_root"),
        base_dir=run_dir,
        repo_root=repo,
        prefer_base=False,
    )
    # Prefetch runs from the caller's directory, replay from the repository.
    explicit_root = Path(market_data_root).absolute() if market_data_root is not None else None
    if colo is None:
        resolved_market_data_root = explicit_root or saved_root
    else:
        default_root = colo_root(DEFAULT_MARKET_DATA_BASE, colo)
        resolved_market_data_root = explicit_root or default_root
        if resolved_market_data_root.name != colo:
            raise ValueError(f"--market-data-root must end in /{colo} for --colo {colo}")

        # Only infer a site from the standard market_data/<colo> layout.
        if (
            saved_root is not None
            and saved_root.parent.name == "market_data"
            and COLO_NAME.fullmatch(saved_root.name)
            and saved_root.name != colo
        ):
            warnings.warn(
                f"Simulation used {saved_root.name} recordings. Replaying from {colo} "
                "may change packet arrival times and signal values.",
                stacklevel=2,
            )

    # Only the CSVs the run names: a file it did not ask for may be a stale
    # one from an earlier run in the same directory.
    resolved_actions_csv = (
        Path(actions_csv)
        if actions_csv is not None
        else _optional_resolved_path(
            output.get("actions_csv"),
            base_dir=run_dir,
            repo_root=repo,
            prefer_base=False,
        )
    )
    resolved_responses_csv = _optional_resolved_path(
        output.get("responses_csv"),
        base_dir=run_dir,
        repo_root=repo,
        prefer_base=False,
    )
    # Fills are in `fills_csv`; a run from before simulations wrote one has
    # them as `fill` rows in `responses_csv`.
    resolved_fills_csv = (
        Path(fills_csv)
        if fills_csv is not None
        else _optional_resolved_path(
            output.get("fills_csv", output.get("responses_csv")),
            base_dir=run_dir,
            repo_root=repo,
            prefer_base=False,
        )
    )

    resolved_binary_path = _viewer_binary_path(
        binary_path,
        repo_root=repo,
        prefer_prebuilt_binary=prefer_prebuilt_binary,
    )

    return SimulationViewerRequest(
        run_dir=run_dir,
        simulation_path=simulation_path,
        strategy_path=strategy_path,
        signal=signal,
        # One name per market: simulation output uses a renamed venue's
        # current name, older specs may use its old one.
        viewer_instruments=tuple(
            dict.fromkeys(canonical_instrument_id(item) for item in inferred_viewer_instruments)
        ),
        traded_instrument=canonical_instrument_id(inferred_traded[0]) if inferred_traded else None,
        additional_traded_instruments=tuple(
            canonical_instrument_id(item) for item in inferred_traded[1:]
        ),
        start=request_start,
        end=request_end,
        init=request_init,
        market_data_root=resolved_market_data_root,
        colo=colo,
        actions_csv=resolved_actions_csv,
        responses_csv=resolved_responses_csv,
        fills_csv=resolved_fills_csv,
        book_depth=book_depth,
        reference_book_depth=reference_book_depth,
        traded_book_depth=traded_book_depth,
        binary_path=resolved_binary_path,
    )


def resolve_simulation_run(
    simulation: str | Path,
    *,
    repo_root: str | Path | None = None,
) -> Path:
    repo = _repo_root(repo_root)
    raw = Path(simulation)
    candidates: list[Path] = []
    if raw.is_absolute():
        candidates.append(raw)
    else:
        candidates.extend(
            [
                Path.cwd() / raw,
                repo / raw,
                repo / "tests" / "fixtures" / "simulations" / raw,
            ]
        )

    seen: set[Path] = set()
    for candidate in candidates:
        normalized = candidate.resolve() if candidate.exists() else candidate.absolute()
        if normalized in seen:
            continue
        seen.add(normalized)
        run_dir = normalized.parent if normalized.name == "simulation.json" else normalized
        if (run_dir / "simulation.json").is_file():
            return run_dir

    searched = ", ".join(str(item) for item in candidates)
    raise FileNotFoundError(f"simulation run not found: {simulation} (searched {searched})")


def serve_simulation_viewer(
    request: SimulationViewerRequest,
    *,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    open_browser: bool = False,
    use_cache: bool = True,
    refresh_cache: bool = False,
    cache_root: str | Path = DEFAULT_CACHE_ROOT,
    source_from_cloud: bool = False,
    remote: str | None = None,
    catalog_root: str | Path | None = None,
    refresh_manifest: bool = False,
    block: bool = True,
) -> SignalViewerServer:
    if (source_from_cloud or remote is not None) and request.colo is None:
        raise ValueError("--colo is required to fetch recordings from the cloud")
    cache_path = (
        simulation_trace_cache_path(request, cache_root=cache_root)
        if use_cache
        else None
    )
    if cache_path is not None and cache_path.is_file() and not refresh_cache:
        print(f"using cached signal viewer trace: {cache_path}", flush=True)
        server = serve_signal_viewer_trace(
            cache_path,
            title=_viewer_title(request),
            host=host,
            port=port,
            open_browser=open_browser,
            block=False,
        )
    else:
        server = build_signal_viewer(
            request.viewer_instruments,
            [request.signal],
            request.start,
            request.end,
            init_time=request.init,
            market_data_root=request.market_data_root,
            binary_path=request.binary_path,
            book_depth=request.book_depth,
            reference_book_depth=request.reference_book_depth,
            traded_book_depth=request.traded_book_depth,
            traded_instruments=request.traded_instruments,
            actions_csv=request.actions_csv,
            responses_csv=request.responses_csv,
            fills_csv=request.fills_csv,
            strategy_source=request.strategy_path,
            feed_settings=_read_json_object(request.strategy_path).get("feed_settings"),
            source_from_cloud=source_from_cloud,
            colo=request.colo,
            remote=remote,
            catalog_root=catalog_root,
            refresh_manifest=refresh_manifest,
            host=host,
            port=port,
            open_browser=open_browser,
            block=False,
        )
        if cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(server.trace_path, cache_path)
            copy_signal_viewer_trace_index(server.trace_path, cache_path)
            print(f"cached signal viewer trace: {cache_path}", flush=True)

    if block:
        _block_until_interrupted(server)
    return server


def focus_simulation_viewer_request(
    request: SimulationViewerRequest,
    *,
    around: int | str | None = None,
    around_action: str | None = None,
    around_fill: str | None = None,
    before: int | str = DEFAULT_FOCUS_BEFORE,
    after: int | str = DEFAULT_FOCUS_AFTER,
) -> SimulationViewerRequest:
    focus_count = sum(
        item is not None for item in (around, around_action, around_fill)
    )
    if focus_count == 0:
        return request
    if focus_count > 1:
        raise ValueError("pass only one of --around, --around-action, or --around-fill")

    if around is not None:
        center_ns = _timestamp_to_ns(around)
    elif around_action is not None:
        center_ns = _action_timestamp_ns(request, around_action)
    elif around_fill is not None:
        center_ns = _fill_timestamp_ns(request, around_fill)
    else:  # pragma: no cover - kept for type narrowing
        raise AssertionError("unreachable focus selector")

    before_ns = _duration_to_ns(before)
    after_ns = _duration_to_ns(after)
    original_start_ns = _timestamp_to_ns(request.start)
    original_end_ns = _timestamp_to_ns(request.end)
    focused_start = max(original_start_ns, center_ns - before_ns, 0)
    focused_end = min(original_end_ns, center_ns + after_ns)
    if focused_end <= focused_start:
        raise ValueError(
            "focused viewer window is empty; check --around/--before/--after"
        )
    focused_init = (
        request.init
        if request.init is not None
        else original_start_ns
        if original_start_ns < focused_start
        else None
    )
    return replace(
        request,
        start=focused_start,
        end=focused_end,
        init=focused_init,
    )


def simulation_trace_cache_path(
    request: SimulationViewerRequest,
    *,
    cache_root: str | Path = DEFAULT_CACHE_ROOT,
) -> Path:
    root = Path(cache_root)
    if not root.is_absolute():
        root = _repo_root(None) / root
    payload = {
        "schema_version": _TRACE_CACHE_SCHEMA_VERSION,
        "run_dir": str(request.run_dir),
        "simulation": _file_hash(request.simulation_path),
        "strategy": _file_hash(request.strategy_path),
        "actions": _file_hash(request.actions_csv),
        "responses": _file_hash(request.responses_csv),
        "fills": _file_hash(request.fills_csv),
        "signal_id": request.signal.id,
        "viewer_instruments": list(request.viewer_instruments),
        "traded_instrument": request.traded_instrument,
        "traded_instruments": list(request.traded_instruments),
        "start": request.start,
        "end": request.end,
        "init": request.init,
        "colo": request.colo,
        "market_data_root": str(request.market_data_root)
        if request.market_data_root is not None
        else None,
        "book_depth": request.book_depth,
        "reference_book_depth": request.reference_book_depth,
        "traded_book_depth": request.traded_book_depth,
    }
    digest = canonical_json_digest(payload, 16)
    return root / f"{request.run_dir.name}-{digest}.trace.json"


def request_summary(request: SimulationViewerRequest) -> JsonObject:
    return {
        "run_dir": str(request.run_dir),
        "simulation_path": str(request.simulation_path),
        "strategy_path": str(request.strategy_path),
        "signal_id": request.signal.id,
        "viewer_instruments": list(request.viewer_instruments),
        "traded_instrument": request.traded_instrument,
        "traded_instruments": list(request.traded_instruments),
        "start": request.start,
        "end": request.end,
        "init": request.init,
        "colo": request.colo,
        "market_data_root": str(request.market_data_root)
        if request.market_data_root is not None
        else None,
        "actions_csv": str(request.actions_csv) if request.actions_csv is not None else None,
        "responses_csv": str(request.responses_csv)
        if request.responses_csv is not None
        else None,
        "fills_csv": str(request.fills_csv) if request.fills_csv is not None else None,
        "book_depth": request.book_depth,
        "reference_book_depth": request.reference_book_depth,
        "traded_book_depth": request.traded_book_depth,
        "binary_path": _binary_path_summary(request.binary_path),
    }


def simulation_action_rows(
    request: SimulationViewerRequest,
    *,
    limit: int | None = None,
) -> list[JsonObject]:
    if request.actions_csv is None:
        return []
    return _limit_rows(
        _simulation_csv_rows(
            request.actions_csv,
            request=request,
            fields=_ACTION_ROW_FIELDS,
            require_fill=False,
        ),
        limit=limit,
    )


def simulation_fill_rows(
    request: SimulationViewerRequest,
    *,
    limit: int | None = None,
) -> list[JsonObject]:
    fills_csv = _fills_csv_for_request(request)
    if fills_csv is None:
        return []
    return _limit_rows(
        _simulation_csv_rows(
            fills_csv,
            request=request,
            fields=_FILL_ROW_FIELDS,
            require_fill=True,
        ),
        limit=limit,
    )


def print_simulation_event_list(
    request: SimulationViewerRequest,
    *,
    include_actions: bool,
    include_fills: bool,
    limit: int | None = DEFAULT_EVENT_LIST_LIMIT,
    json_output: bool = False,
    stream: TextIO | None = None,
) -> None:
    output = stream or sys.stdout
    all_actions = (
        _simulation_csv_rows(
            request.actions_csv,
            request=request,
            fields=_ACTION_ROW_FIELDS,
            require_fill=False,
        )
        if include_actions and request.actions_csv is not None
        else []
    )
    all_fills = (
        _simulation_csv_rows(
            fills_csv,
            request=request,
            fields=_FILL_ROW_FIELDS,
            require_fill=True,
        )
        if include_fills and (fills_csv := _fills_csv_for_request(request)) is not None
        else []
    )

    payload: JsonObject = {}
    if include_actions:
        payload["actions"] = _limit_rows(all_actions, limit=limit)
    if include_fills:
        payload["fills"] = _limit_rows(all_fills, limit=limit)

    if json_output:
        print(json.dumps(payload, indent=2, sort_keys=True), file=output)
        return

    printed = False
    if include_actions:
        _print_event_table(
            "actions",
            payload["actions"],
            total_count=len(all_actions),
            fields=_ACTION_LIST_FIELDS,
            limit=limit,
            stream=output,
        )
        printed = True
    if include_fills:
        if printed:
            print(file=output)
        _print_event_table(
            "fills",
            payload["fills"],
            total_count=len(all_fills),
            fields=_FILL_LIST_FIELDS,
            limit=limit,
            stream=output,
        )


def main(argv: Sequence[str] | None = None) -> int:
    args = _arg_parser().parse_args(argv)
    request = build_simulation_viewer_request(
        args.simulation,
        viewer_instruments=_csv_values(args.instrument),
        traded_instruments=_csv_values(args.traded_instrument),
        start=_timestamp_arg(args.start),
        end=_timestamp_arg(args.end),
        init=_timestamp_arg(args.init),
        market_data_root=args.market_data_root,
        colo=args.colo,
        actions_csv=args.actions_csv,
        fills_csv=args.fills_csv,
        book_depth=args.book_depth,
        reference_book_depth=args.reference_book_depth,
        traded_book_depth=args.traded_book_depth,
        actor_index=args.actor_index,
        binary_path=args.binary_path,
        prefer_prebuilt_binary=not args.no_prebuilt_binary,
    )
    request = focus_simulation_viewer_request(
        request,
        around=_timestamp_arg(args.around),
        around_action=args.around_action,
        around_fill=args.around_fill,
        before=args.before,
        after=args.after,
    )
    if args.print_config:
        print(json.dumps(request_summary(request), indent=2, sort_keys=True))
        return 0

    if args.list_actions or args.list_fills:
        print_simulation_event_list(
            request,
            include_actions=args.list_actions,
            include_fills=args.list_fills,
            limit=None if args.list_limit == 0 else args.list_limit,
            json_output=args.list_json,
        )
        return 0

    serve_simulation_viewer(
        request,
        host=args.host,
        port=args.port,
        open_browser=args.open_browser,
        use_cache=not args.no_cache,
        refresh_cache=args.refresh_cache,
        cache_root=args.cache_root,
        source_from_cloud=args.source_from_cloud,
        remote=args.remote,
        catalog_root=args.catalog_root,
        refresh_manifest=args.refresh_manifest,
        block=True,
    )
    return 0


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Serve signal_viewer for a strategy simulation run. "
            "Pass either a simulation directory or a fixture name under "
            "tests/fixtures/simulations."
        )
    )
    parser.add_argument("simulation", help="simulation run directory or fixture name")
    parser.add_argument(
        "--instrument",
        action="append",
        help=(
            "viewer instrument; may be repeated or comma-separated. Defaults to the "
            "traded simulator instruments first, followed by simulation instruments."
        ),
    )
    parser.add_argument(
        "--traded-instrument",
        action="append",
        help=(
            "traded simulator instrument; may be repeated or comma-separated. "
            "Defaults to simulator.instrument or simulators[].instrument."
        ),
    )
    parser.add_argument("--start", help="override simulation start timestamp or ns")
    parser.add_argument("--end", help="override simulation end timestamp or ns")
    parser.add_argument("--init", help="override warmup timestamp or ns")
    focus = parser.add_mutually_exclusive_group()
    focus.add_argument(
        "--around",
        help="center the visible window on a timestamp, given as ns or ISO-8601",
    )
    focus.add_argument(
        "--around-action",
        metavar="INTERNAL_ORDER_ID",
        help="center the visible window on the first matching simulation action",
    )
    focus.add_argument(
        "--around-fill",
        metavar="INTERNAL_ORDER_ID",
        help=(
            "center the visible window on the first matching simulation fill; "
            "matches internal_order_id, fill_id, transaction_hash, or "
            "venue_order_id"
        ),
    )
    parser.add_argument(
        "--before",
        default=DEFAULT_FOCUS_BEFORE,
        help=f"focused-window padding before the center timestamp (default: {DEFAULT_FOCUS_BEFORE})",
    )
    parser.add_argument(
        "--after",
        default=DEFAULT_FOCUS_AFTER,
        help=f"focused-window padding after the center timestamp (default: {DEFAULT_FOCUS_AFTER})",
    )
    parser.add_argument(
        "--list-actions",
        action="store_true",
        help="print simulation actions in the selected window and exit",
    )
    parser.add_argument(
        "--list-fills",
        action="store_true",
        help="print simulation fills in the selected window and exit",
    )
    parser.add_argument(
        "--list-limit",
        type=_non_negative_int,
        default=DEFAULT_EVENT_LIST_LIMIT,
        help=(
            "maximum rows per event list, or 0 for all rows "
            f"(default: {DEFAULT_EVENT_LIST_LIMIT})"
        ),
    )
    parser.add_argument(
        "--list-json",
        action="store_true",
        help="print --list-actions/--list-fills output as JSON",
    )
    parser.add_argument(
        "--market-data-root",
        help="override simulation market_data_root (must end in /<colo> with --colo)",
    )
    parser.add_argument("--actions-csv", help="override simulation actions CSV")
    parser.add_argument("--fills-csv", help="explicit fills/responses CSV")
    parser.add_argument("--book-depth", type=int, help="single depth for every book")
    parser.add_argument(
        "--reference-book-depth",
        type=int,
        default=DEFAULT_REFERENCE_BOOK_DEPTH,
        help=f"depth for reference books when --book-depth is unset (default: {DEFAULT_REFERENCE_BOOK_DEPTH})",
    )
    parser.add_argument(
        "--traded-book-depth",
        type=int,
        default=DEFAULT_TRADED_BOOK_DEPTH,
        help=f"depth for traded books when --book-depth is unset (default: {DEFAULT_TRADED_BOOK_DEPTH})",
    )
    parser.add_argument("--actor-index", type=int, default=0)
    parser.add_argument("--binary-path", help="signal_sampling binary path")
    parser.add_argument(
        "--no-prebuilt-binary",
        action="store_true",
        help="do not auto-use target/release/signal_sampling or target/debug/signal_sampling",
    )
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--open-browser", action="store_true")
    parser.add_argument("--cache-root", default=DEFAULT_CACHE_ROOT)
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--refresh-cache", action="store_true")
    parser.add_argument("--source-from-cloud", action="store_true")
    parser.add_argument(
        "--colo",
        help="the colo whose recordings to fetch; required with --source-from-cloud",
    )
    parser.add_argument("--remote")
    parser.add_argument(
        "--catalog-root",
        help="manifest cache directory (appends /<colo> unless already present)",
    )
    parser.add_argument("--refresh-manifest", action="store_true")
    parser.add_argument(
        "--print-config",
        action="store_true",
        help="print inferred viewer config and exit without starting a server",
    )
    return parser


def _action_timestamp_ns(request: SimulationViewerRequest, internal_order_id: str) -> int:
    if request.actions_csv is None:
        raise ValueError("--around-action requires an actions CSV")
    return _matching_csv_timestamp_ns(
        request.actions_csv,
        match_fields=("internal_order_id",),
        match_value=internal_order_id,
        description=f"action {internal_order_id}",
    )


def _fill_timestamp_ns(request: SimulationViewerRequest, fill_id: str) -> int:
    fills_csv = _fills_csv_for_request(request)
    if fills_csv is None:
        raise ValueError("--around-fill requires a fills/responses CSV")
    return _matching_csv_timestamp_ns(
        fills_csv,
        match_fields=(
            "internal_order_id",
            "fill_id",
            "transaction_hash",
            "venue_order_id",
        ),
        match_value=fill_id,
        description=f"fill {fill_id}",
        require_fill=True,
    )


def _fills_csv_for_request(request: SimulationViewerRequest) -> Path | None:
    _, fills_csv = _simulation_response_paths(
        request.responses_csv, request.fills_csv, request.actions_csv
    )
    return fills_csv


def _simulation_csv_rows(
    path: Path,
    *,
    request: SimulationViewerRequest,
    fields: Sequence[str],
    require_fill: bool,
) -> list[JsonObject]:
    if not path.is_file():
        raise FileNotFoundError(f"simulation CSV does not exist: {path}")
    start_ns = _timestamp_to_ns(request.start)
    end_ns = _timestamp_to_ns(request.end)
    rows: list[JsonObject] = []
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if require_fill and not _is_fill_row(row):
                continue
            raw_timestamp = row.get("timestamp")
            if raw_timestamp is None:
                raise ValueError(f"{path} row is missing timestamp")
            timestamp_ns = _timestamp_to_ns(raw_timestamp)
            if not (start_ns <= timestamp_ns < end_ns):
                continue
            rows.append(_simulation_event_row(row, timestamp_ns, fields=fields))
    return rows


def _simulation_event_row(
    row: dict[str, str],
    timestamp_ns: int,
    *,
    fields: Sequence[str],
) -> JsonObject:
    event: JsonObject = {
        "timestamp_ns": timestamp_ns,
        "timestamp_iso": format_timestamp_ns(timestamp_ns),
    }
    for field in fields:
        event[field] = row.get(field, "")
    return event


def _limit_rows(rows: list[JsonObject], *, limit: int | None) -> list[JsonObject]:
    if limit is None:
        return rows
    return rows[:limit]


def _print_event_table(
    title: str,
    rows: list[JsonObject],
    *,
    total_count: int,
    fields: Sequence[str],
    limit: int | None,
    stream: TextIO,
) -> None:
    print(f"{title} ({len(rows)} of {total_count})", file=stream)
    if not rows:
        return

    widths = {
        field: max(len(field), *(len(_table_value(row.get(field))) for row in rows))
        for field in fields
    }
    print(
        "  ".join(field.ljust(widths[field]) for field in fields),
        file=stream,
    )
    for row in rows:
        print(
            "  ".join(_table_value(row.get(field)).ljust(widths[field]) for field in fields),
            file=stream,
        )
    if limit is not None and total_count > len(rows):
        print(f"... pass --list-limit 0 to show all {total_count} rows", file=stream)


def _table_value(value: Any) -> str:
    return "" if value is None else str(value)


def _matching_csv_timestamp_ns(
    path: Path,
    *,
    match_fields: Sequence[str],
    match_value: str,
    description: str,
    require_fill: bool = False,
) -> int:
    if not path.is_file():
        raise FileNotFoundError(f"simulation CSV does not exist: {path}")
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if require_fill and not _is_fill_row(row):
                continue
            if any(str(row.get(field, "")) == match_value for field in match_fields):
                timestamp = row.get("timestamp")
                if timestamp is None:
                    raise ValueError(f"{path} row for {description} is missing timestamp")
                return _timestamp_to_ns(timestamp)
    fields = ", ".join(match_fields)
    raise ValueError(f"could not find {description} in {path} by {fields}")


def _is_fill_row(row: dict[str, str]) -> bool:
    return (row.get("response_type") or "") in _SIMULATION_FILL_RESPONSE_TYPES


def _duration_to_ns(value: int | str) -> int:
    if isinstance(value, int):
        if value < 0:
            raise ValueError("duration must be non-negative")
        return value
    raw = str(value).strip()
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(ns|us|ms|s|m)?", raw)
    if match is None:
        raise ValueError(f"invalid duration {value!r}; use ns, us, ms, s, or m")
    amount = Decimal(match.group(1))
    unit = match.group(2) or "s"
    ns = int(amount * _DURATION_UNITS_NS[unit])
    if ns < 0:
        raise ValueError("duration must be non-negative")
    return ns


def _timestamp_to_ns(value: int | str) -> int:
    if isinstance(value, int):
        return value
    raw = str(value).strip()
    if raw.isdigit():
        return int(raw)
    if "T" not in raw and " " in raw:
        raw = raw.replace(" ", "T", 1)
    if raw.endswith("Z"):
        raw = f"{raw[:-1]}+00:00"
    match = re.fullmatch(
        r"(.+T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?([+-]\d{2}:\d{2})?",
        raw,
    )
    if match is None:
        raise ValueError(f"invalid timestamp {value!r}; use ns or ISO-8601")
    head, fraction, offset = match.groups()
    base = f"{head}{offset or ''}"
    parsed = datetime.fromisoformat(base)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    utc = parsed.astimezone(timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = utc - epoch
    seconds = delta.days * 86_400 + delta.seconds
    fraction_ns = int((fraction or "").ljust(9, "0"))
    return seconds * NS_PER_SECOND + fraction_ns


def _viewer_instruments(
    raw: Any,
    *,
    traded_instruments: Sequence[str],
    override: Sequence[str] | None,
) -> list[str]:
    if override:
        instruments = [str(item) for item in override]
    else:
        if raw is None:
            instruments = []
        elif isinstance(raw, Sequence) and not isinstance(raw, str | bytes | bytearray):
            instruments = [str(item) for item in raw]
        else:
            raise ValueError("simulation instruments must be a list")
        if traded_instruments:
            instruments = [*traded_instruments, *instruments]
    instruments = [item for item in dict.fromkeys(instruments) if item]
    if not instruments:
        raise ValueError("no viewer instruments inferred; pass --instrument")
    return instruments


def _simulator_instruments(payload: JsonObject, path: Path) -> list[str]:
    instruments: list[str] = []
    simulator = payload.get("simulator")
    if simulator is not None:
        if not isinstance(simulator, dict):
            raise ValueError(f"{path} simulator must be a JSON object")
        instruments.extend(_normalize_instruments([simulator.get("instrument")]))

    simulators = payload.get("simulators")
    if simulators is not None:
        if not isinstance(simulators, Sequence) or isinstance(
            simulators, str | bytes | bytearray
        ):
            raise ValueError(f"{path} simulators must be a JSON array")
        for item in simulators:
            if not isinstance(item, dict):
                raise ValueError(f"{path} simulators entries must be JSON objects")
            instruments.extend(_normalize_instruments([item.get("instrument")]))

    return _normalize_instruments(instruments)


def _normalize_instruments(values: Sequence[Any] | None) -> list[str]:
    if values is None:
        return []
    if isinstance(values, str):
        values = [values]
    instruments: list[str] = []
    for value in values:
        if value is None:
            continue
        instrument = str(value).strip()
        if instrument:
            instruments.append(instrument)
    return list(dict.fromkeys(instruments))


def _viewer_binary_path(
    binary_path: str | Path | Sequence[str | Path] | None,
    *,
    repo_root: Path,
    prefer_prebuilt_binary: bool,
) -> str | Path | Sequence[str | Path] | None:
    if binary_path is not None:
        return binary_path
    from monte._cargo import (
        SIGNAL_SAMPLING_BINARY_ENV,
        cargo_manifest_path,
        prebuilt_binary_override,
    )

    override = prebuilt_binary_override(SIGNAL_SAMPLING_BINARY_ENV)
    if override is not None:
        return override
    if cargo_manifest_path() is not None:
        return None
    if not prefer_prebuilt_binary:
        return None
    executable = "signal_sampling.exe" if _is_windows() else "signal_sampling"
    for candidate in (
        repo_root / "target" / "release" / executable,
        repo_root / "target" / "debug" / executable,
    ):
        if candidate.is_file():
            return candidate
    return None


def _resolve_path(
    value: Any,
    *,
    base_dir: Path,
    repo_root: Path,
    prefer_base: bool,
) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError(f"path value must be a non-empty string: {value!r}")
    path = Path(value)
    if path.is_absolute():
        return path
    candidates = [base_dir / path, repo_root / path] if prefer_base else [repo_root / path, base_dir / path]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def _optional_resolved_path(
    value: Any,
    *,
    base_dir: Path,
    repo_root: Path,
    prefer_base: bool,
) -> Path | None:
    if value is None:
        return None
    return _resolve_path(value, base_dir=base_dir, repo_root=repo_root, prefer_base=prefer_base)


def _repo_root(value: str | Path | None) -> Path:
    if value is not None:
        return Path(value)
    return Path(__file__).resolve().parents[3]


def _read_json_object(path: Path) -> JsonObject:
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return payload


def _override_or_required(
    override: int | str | None,
    payload: JsonObject,
    key: str,
    path: Path,
) -> int | str:
    if override is not None:
        return override
    value = payload.get(key)
    if isinstance(value, int | str):
        return value
    raise ValueError(f"{path} must contain {key}")


def _timestamp_arg(value: str | None) -> int | str | None:
    if value is None:
        return None
    raw = value.strip()
    return int(raw) if raw.isdigit() else raw


def _non_negative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be non-negative")
    return parsed


def _csv_values(values: Sequence[str] | None) -> list[str] | None:
    if not values:
        return None
    result: list[str] = []
    for value in values:
        result.extend(item.strip() for item in value.split(",") if item.strip())
    return result


def _file_hash(path: Path | None) -> str | None:
    if path is None or not path.is_file():
        return None
    return file_sha256(path)


def _binary_path_summary(value: Path | str | Sequence[Path | str] | None) -> str | list[str] | None:
    if value is None:
        return None
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [str(item) for item in value]
    return str(value)


def _viewer_title(request: SimulationViewerRequest) -> str:
    instruments = ", ".join(request.viewer_instruments)
    return f"Signal viewer: {request.run_dir.name} {instruments}"


def _block_until_interrupted(server: SignalViewerServer) -> None:
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()


def _is_windows() -> bool:
    return os.name == "nt"


__all__ = [
    "DEFAULT_CACHE_ROOT",
    "DEFAULT_EVENT_LIST_LIMIT",
    "DEFAULT_HOST",
    "DEFAULT_PORT",
    "SimulationViewerRequest",
    "build_simulation_viewer_request",
    "focus_simulation_viewer_request",
    "main",
    "request_summary",
    "resolve_simulation_run",
    "serve_simulation_viewer",
    "simulation_action_rows",
    "simulation_fill_rows",
    "simulation_trace_cache_path",
]
