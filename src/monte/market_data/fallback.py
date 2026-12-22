"""Tier B per-segment Tardis fallback and colo-to-colo latency shifting helpers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import json
import shlex
import subprocess
from pathlib import Path
from typing import Any, Callable

from monte._cargo import cargo_profile_args, prebuilt_binary_override
from monte.market_data.avro_header import read_avro_metadata
from monte.market_data.catalog import DEFAULT_CHANNEL
from monte.market_data.segment_paths import parse_avro_window, resolve_contained_path
from monte.market_data.sync import FetchPlan, ObjectStore

TOKYO_TARDIS_FALLBACK_VENUES: frozenset[str] = frozenset(
    {
        "BINANCE",
        "BITGET",
        "BYBIT",
        "GATE",
        "HYPERLIQUID",
        "LIGHTER",
        "OKX",
        "UPBIT",
    }
)

KNOWN_COLOS: frozenset[str] = frozenset({"tok", "fal", "nova", "lon"})

_TARDIS_EXCHANGE_COLOS: dict[str, str] = {
    "binance": "tok",
    "binance-futures": "tok",
    "bitget": "tok",
    "bitget-futures": "tok",
    "bybit": "tok",
    "bybit-spot": "tok",
    "gate": "tok",
    "gate-io": "tok",
    "gate-io-futures": "tok",
    "hyperliquid": "tok",
    "lighter": "tok",
    "okx": "tok",
    "okex": "tok",
    "okex-swap": "tok",
    "upbit": "tok",
    "coinbase": "nova",
    "kraken": "lon",
    "polymarket": "lon",
}

_COLO_LATENCY_MS: dict[tuple[str, str], int] = {
    ("fal", "lon"): 12,
    ("fal", "nova"): 45,
    ("fal", "tok"): 118,
    ("lon", "nova"): 36,
    ("lon", "tok"): 112,
    ("nova", "tok"): 106,
}

PRIMARY_ROTATION_TOLERANCE_NS = 5 * 1_000_000_000
FILE_SEARCH_SLACK_NS = 1_000_000_000
MIN_EDGE_FALLBACK_GAP_NS = 1_000_000_000
DAY_NS = 24 * 60 * 60 * 1_000_000_000

Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]


def get_tardis_colo_for_exchange(exchange: str) -> str | None:
    """Return the physical recording colo where Tardis records `exchange`, or `None`.

    Accepts either a Tardis exchange ID (e.g. ``"coinbase"``, ``"binance-futures"``)
    or a canonical ``monte`` venue name (e.g. ``"COINBASE"``, ``"BINANCE"``).
    """
    return _TARDIS_EXCHANGE_COLOS.get(exchange.strip().lower())


def get_latency_between(colo0: str, colo1: str) -> int | None:
    """Symmetric one-way network propagation latency in milliseconds between two colos.

    Returns ``0`` when ``colo0 == colo1`` (for any known colo), or ``None`` if
    either colo is unknown.
    """
    a = colo0.strip().lower()
    b = colo1.strip().lower()
    if a not in KNOWN_COLOS or b not in KNOWN_COLOS:
        return None
    if a == b:
        return 0
    pair = (a, b) if a < b else (b, a)
    return _COLO_LATENCY_MS.get(pair)


def get_latency_between_ns(colo0: str, colo1: str) -> int | None:
    """Symmetric one-way network propagation latency in nanoseconds between two colos."""
    ms = get_latency_between(colo0, colo1)
    return None if ms is None else ms * 1_000_000


def get_tardis_shift_ns(instrument: str, target_colo: str) -> int | None:
    """Receive-timestamp shift (ns) to simulate `target_colo` recording from `trds`.

    Returns ``None`` if the instrument's venue has no known Tardis recording colo
    or `target_colo` is unknown.
    """
    if "." not in instrument:
        return None
    venue = instrument.split(".", 1)[0]
    tardis_colo = get_tardis_colo_for_exchange(venue)
    if tardis_colo is None:
        return None
    return get_latency_between_ns(tardis_colo, target_colo)


def validate_fallback_colos(
    colo: str,
    fallback_colos: Sequence[str] | None,
) -> tuple[str, ...]:
    """Validate ordered fallback colos against primary `colo`.

    Currently only ``trds`` is supported, and primary ``colo`` must be a known
    colo in the latency matrix so cross-region Tardis data can be shifted
    accurately.
    """
    if not fallback_colos:
        return ()
    seen: list[str] = []
    for raw in fallback_colos:
        fc = str(raw).strip()
        if not fc:
            continue
        if fc != "trds":
            raise ValueError(f"unsupported fallback colo {fc!r}; only 'trds' is supported")
        if colo.strip().lower() not in KNOWN_COLOS:
            raise ValueError(
                f"fallback colo 'trds' requires a known primary colo in {sorted(KNOWN_COLOS)} (got {colo!r})"
            )
        if fc not in seen:
            seen.append(fc)
    return tuple(seen)


def allows_tardis_fallback(instrument: str, target_colo: str | None = None) -> bool:
    """True when `instrument` is eligible for `trds` fallback.

    When `target_colo` is omitted, checks zero-shift Tokyo-native eligibility.
    When `target_colo` is given, returns True whenever `get_tardis_shift_ns` is defined.
    """
    if target_colo is not None:
        return get_tardis_shift_ns(instrument, target_colo) is not None
    if "." not in instrument:
        return False
    venue = instrument.split(".", 1)[0].upper()
    return venue in TOKYO_TARDIS_FALLBACK_VENUES


def format_utc_iso(ts_ns: int) -> str:
    seconds, nanos = divmod(ts_ns, 1_000_000_000)
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    fraction = f".{nanos:09d}".rstrip("0") if nanos else ""
    return f"{dt:%Y-%m-%dT%H:%M:%S}{fraction}Z"


def missing_tardis_backfill_message(
    instrument: str,
    start_ns: int,
    end_ns: int,
    market_data_root: str | Path,
) -> str:
    """Return an actionable archive-only message explaining how to backfill `trds`."""
    start_iso = format_utc_iso(start_ns)
    end_iso = format_utc_iso(end_ns)
    return (
        f"no primary or Tardis fallback archive covers {instrument} for [{start_iso}, {end_iso}).\n"
        f"Fallback is archive-only (it does not call the Tardis API during prefetch or replay).\n"
        f"To populate the trds archive, run:\n"
        f"  MARKET_DATA_RECORDED_INSTRUMENTS=./tardis-instruments.json \\\n"
        f"  PYTHONPATH=src python3 scripts/market_data/backfill.py run \\\n"
        f"    --exchange tardis \\\n"
        f"    --start {start_iso} \\\n"
        f"    --end {end_iso} \\\n"
        f"    --market-data-root {shlex.quote(str(market_data_root))}"
    )


def _utc_dates_for_range(start_ns: int, end_ns: int) -> list[str]:
    if start_ns >= end_ns:
        return []
    day = (start_ns // DAY_NS) * DAY_NS
    out: list[str] = []
    while day < end_ns:
        dt = datetime.fromtimestamp(day / 1_000_000_000, tz=timezone.utc)
        out.append(dt.strftime("%Y-%m-%d"))
        day += DAY_NS
    return out


def find_catalog_gaps(
    catalog_root: str | Path,
    instrument: str,
    start_ns: int,
    end_ns: int,
    *,
    channel: str = "default",
    require_end_coverage: bool = False,
) -> list[tuple[int, int]]:
    """Return uncovered `(gap_start_ns, gap_end_ns)` intervals in `[start_ns, end_ns)`.

    Reads local catalog `manifest.json` files for `instrument` under
    `catalog_root` and bridges normal live rotation jitter (< 5 s).
    """
    if start_ns >= end_ns:
        return []
    if "." not in instrument:
        return [(start_ns, end_ns)]
    exchange, symbol = instrument.split(".", 1)
    root = Path(catalog_root)
    intervals: list[tuple[int, int]] = []
    for date_str in _utc_dates_for_range(start_ns, end_ns):
        manifest_path = root / exchange / symbol / channel / date_str / "manifest.json"
        if not manifest_path.is_file():
            continue
        try:
            manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for seg in manifest.get("segments", ()):
            s = seg.get("start_ns")
            if not isinstance(s, int):
                continue
            e = seg.get("end_ns")
            seg_end = e if isinstance(e, int) else end_ns
            clamped_s = max(s, start_ns)
            clamped_e = min(seg_end, end_ns)
            if clamped_s < clamped_e:
                intervals.append((clamped_s, clamped_e))

    return uncovered_intervals(
        intervals, start_ns, end_ns, require_end_coverage=require_end_coverage
    )


def uncovered_intervals(
    intervals: list[tuple[int, int]],
    start_ns: int,
    end_ns: int,
    *,
    allow_jitter: bool = True,
    require_end_coverage: bool = False,
) -> list[tuple[int, int]]:
    """Find gaps between clipped segment windows, allowing recorder rotation jitter."""
    if not intervals:
        return [(start_ns, end_ns)]

    tolerance = PRIMARY_ROTATION_TOLERANCE_NS if allow_jitter else 0
    merged: list[list[int]] = []
    for s, e in sorted(intervals):
        if merged and s <= merged[-1][1] + tolerance:
            if e > merged[-1][1]:
                merged[-1][1] = e
        else:
            merged.append([s, e])

    if allow_jitter and merged[0][0] - start_ns < MIN_EDGE_FALLBACK_GAP_NS:
        merged[0][0] = start_ns
    if (
        allow_jitter
        and not require_end_coverage
        and end_ns - merged[-1][1] < MIN_EDGE_FALLBACK_GAP_NS
    ):
        merged[-1][1] = end_ns

    gaps: list[tuple[int, int]] = []
    cursor = start_ns
    for s, e in merged:
        if cursor < s:
            gaps.append((cursor, s))
        cursor = max(cursor, e)
    if cursor < end_ns:
        gaps.append((cursor, end_ns))
    return gaps


def _replay_coverage(
    root: Path, instrument: str, windows: list[tuple[int, int, bool]]
) -> list[list[tuple[int, int]]] | None:
    """Ask replay to resolve the market, compile schemas and select each seed."""
    if not (root / "tardis").is_dir():
        return None
    repo = Path(__file__).resolve().parents[3]
    binary = prebuilt_binary_override("MONTE_TARDIS_PREFETCH_BINARY")
    release = repo / "target/release/tardis_prefetch"
    if binary is not None:
        command = [str(binary.resolve())]
    elif release.is_file():
        command = [str(release)]
    else:
        command = [
            "cargo", "run", "--quiet", *cargo_profile_args(),
            "--manifest-path", str(repo / "Cargo.toml"), "--bin", "tardis_prefetch",
        ]
    request = {
        "root": str(root.resolve()),
        "instrument": instrument,
        "windows": [(start, end) for start, end, _ in windows],
    }
    result = subprocess.run(command, input=json.dumps(request), text=True, capture_output=True)
    if result.returncode:
        raise ValueError(result.stderr.strip() or f"Tardis prefetch failed for {instrument}")
    return json.loads(result.stdout)


def _check_unresolved_market(
    catalog_root: Path, data_root: Path, instrument: str, start_ns: int, end_ns: int,
) -> None:
    """Use manifest paths for diagnostics when no header identifies the market."""
    venue, symbol = instrument.split(".", 1)
    present = []
    for day in _utc_dates_for_range(max(0, start_ns - FILE_SEARCH_SLACK_NS), end_ns):
        manifest = resolve_contained_path(
            catalog_root, f"{venue}/{symbol}/{DEFAULT_CHANNEL}/{day}/manifest.json"
        )
        if not manifest.is_file():
            continue
        for segment in json.loads(manifest.read_text()).get("segments", []):
            if not isinstance(segment, dict):
                continue
            path = resolve_contained_path(data_root, segment["path"])
            window = parse_avro_window(path)
            if not window or window[0] >= end_ns or (window[1] is not None and window[1] <= start_ns):
                continue
            if not path.is_file():
                continue
            try:
                read_avro_metadata(path, require_complete_header=True)
            except (OSError, ValueError) as error:
                raise ValueError(f"unreadable Tardis segment {path}: {error}") from error
            present.append(str(path))
    if present:
        raise ValueError(
            f"Replay could not resolve {instrument} from the Tardis archive. "
            "Check the market definitions and sidecars for these manifest entries:\n"
            + "\n".join(present)
        )


def prefetch_tardis_gaps(
    *,
    instruments: Sequence[str],
    start_ns: int,
    end_ns: int,
    primary_colo: str,
    primary_catalog_root: str | Path,
    fallback_market_data_root: str | Path,
    fallback_catalog_root: str | Path,
    fallback_store: ObjectStore,
    channel: str = "default",
    require_end_coverage: bool = False,
    execute: bool = True,
    refresh_manifest: bool = False,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
) -> tuple[list[FetchPlan], list[str]]:
    """Prefetch `trds` segments only for uncovered primary gaps on supported venues.

    Queries `trds` at `[gap_start - shift_ns, gap_end - shift_ns)` so the
    downloaded segments cover the shifted target-colo window. Verify the files
    replay will read after all downloads for the instrument, including local
    backfills. Reject overlapping segments before replay can duplicate events.
    Returns `(plans, missing_messages)` where `missing_messages` lists actionable
    archive-only backfill instructions for any gap that `trds` also does not cover.
    """
    from monte.signal_sampling.cloud_prefetch import prefetch_market_data

    plans: list[FetchPlan] = []
    missing_messages: list[str] = []
    for instrument in instruments:
        shift_ns = get_tardis_shift_ns(instrument, primary_colo)
        if shift_ns is None:
            continue
        gaps = find_catalog_gaps(
            primary_catalog_root,
            instrument,
            start_ns,
            end_ns,
            channel=channel,
            require_end_coverage=require_end_coverage,
        )
        windows = []
        for gap_start, gap_end in gaps:
            tardis_start = max(0, gap_start - shift_ns)
            tardis_end = max(0, gap_end - shift_ns)
            if tardis_start >= tardis_end:
                continue
            windows.append((tardis_start, tardis_end, gap_end == end_ns))
            gap_plans = prefetch_market_data(
                instruments=[instrument],
                # Fetch the previous partition when replay can see a segment
                # spanning midnight. Keep the download filter on the exact gap.
                start=max(0, tardis_start - FILE_SEARCH_SLACK_NS),
                end=tardis_end,
                market_data_root=fallback_market_data_root,
                catalog_root=fallback_catalog_root,
                store=fallback_store,
                channel=channel,
                execute=execute,
                refresh_manifest=refresh_manifest,
                rclone_bin=rclone_bin,
                runner=runner,
                segment_window_start=tardis_start,
                segment_window_end=tardis_end,
                ignore_missing_manifest=True,
            )
            plans.extend(gap_plans)

        if not execute or not windows:
            continue
        # Downloading a later gap can change which market directory replay selects.
        data_root = Path(fallback_market_data_root)
        coverage = _replay_coverage(data_root, instrument, windows) if channel == DEFAULT_CHANNEL else None
        if coverage is None:
            if channel == DEFAULT_CHANNEL:
                for start, end, _ in windows:
                    _check_unresolved_market(Path(fallback_catalog_root), data_root, instrument, start, end)
            coverage = [[] for _ in windows]
        for (start, end, final), intervals in zip(windows, coverage, strict=True):
            for missing_start, missing_end in uncovered_intervals(
                intervals, start, end, require_end_coverage=require_end_coverage and final
            ):
                missing_messages.append(
                    missing_tardis_backfill_message(
                        instrument, missing_start, missing_end, fallback_market_data_root
                    )
                )
    return plans, missing_messages
