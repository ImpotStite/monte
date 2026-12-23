"""Prefetch funding independently of the simulation's order book colo."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from monte.market_data.sync import FetchPlan, ObjectStore
    from monte.signal_sampling.cloud_prefetch import Runner


FUNDING_VENUES = frozenset(
    {
        "AFPERPS",
        "BINANCE",
        "BYBIT",
        "HYPERLIQUID",
        "ATLAS",
        "BASED",
        "BITGET",
        "CDC",
        "EXTENDED",
        "GATE",
        "HELLOTRADE",
        "KALSHI",
        "KUCOIN",
        "LIGHTER",
        "OKX",
        "QFEX",
        "TRAVIX",
    }
)


OPEN_PREFIX = "univ/funding-open/v1"
DAY = 86_400_000_000_000


def snapshot_name(instrument: str) -> str:
    if not instrument or any(c in instrument for c in "/\\\r\n\0"):
        raise ValueError(f"invalid funding instrument {instrument!r}")
    return f"{instrument}.avro"


def prefetch_range(
    *,
    instruments: Sequence[str],
    start: int | str,
    end: int | str,
    market_data_root: str | Path,
    catalog_root: str | Path,
    store: ObjectStore,
    execute: bool = True,
    refresh_manifest: bool = False,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
) -> list[FetchPlan]:
    """Use finalized partitions up to midnight and rolling snapshots thereafter."""
    from monte.market_data.sync import FetchPlan, SyncAction
    from monte.signal_sampling.cloud_prefetch import prefetch_market_data
    from monte.signal_sampling.historical_dispatch import parse_timestamp_ns

    start, end = parse_timestamp_ns(start), parse_timestamp_ns(end)
    if start >= end:
        raise ValueError("expected a nonempty funding interval")
    today = time.time_ns() // DAY * DAY
    plans = []
    if start < min(today, end):
        plans = prefetch_market_data(
            instruments=instruments,
            start=start,
            end=min(today, end),
            market_data_root=market_data_root,
            catalog_root=catalog_root,
            store=store,
            execute=execute,
            refresh_manifest=refresh_manifest,
            rclone_bin=rclone_bin,
            runner=runner,
            ignore_missing_manifest=True,
        )
    if end <= today or not instruments:
        return plans

    cache = Path(market_data_root) / ".funding-open"
    remote = store.remote_path(OPEN_PREFIX)
    names = [snapshot_name(instrument) for instrument in instruments]
    plans.append(
        FetchPlan(
            actions=tuple(
                SyncAction(
                    kind="download_snapshot", local_path=str(cache / name), remote_path=f"{remote}/{name}"
                )
                for name in names
            )
        )
    )
    if execute:
        cache.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=cache) as tmp:
            files = Path(tmp) / "files"
            files.write_text("\n".join(names) + "\n")
            command = [rclone_bin, "copy", remote, tmp, "--files-from-raw", str(files), "--no-traverse"]
            if runner:
                runner(command)
            else:
                subprocess.run(command, check=True)
            for name in names:
                source = Path(tmp) / name
                if source.exists():
                    source.replace(cache / name)
    return plans


def funding_instruments(payload: dict[str, Any]) -> list[str]:
    if not payload.get("include_funding"):
        return []
    simulators = payload.get("simulators") or [payload.get("simulator", {})]
    ids = {item["instrument"] for item in simulators if "instrument" in item}
    # Case positions replace the batch default, including an empty override.
    defaults = payload.get("starting_positions", {})
    for case in payload.get("strategy_cases") or [{}]:
        positions = case.get("starting_positions")
        if positions is None:
            positions = defaults
        ids.update(name for name, position in positions.items() if position != 0)

    perps = []
    for name in sorted(ids):
        venue, _, symbol = name.partition(".")
        if venue in {"POLYMARKET", "PENDLE", "PENDLELOB"} or "OUTCOME" in symbol.split(".")[:2]:
            continue
        if venue == "KALSHI":
            if not symbol.startswith("PERP."):
                continue
        elif not symbol.endswith("P") or symbol.endswith("GBP"):
            continue
        if venue not in FUNDING_VENUES:
            raise ValueError(f"unsupported funding instrument {name} with include_funding enabled")
        perps.append(name)
    return perps


def prefetch_funding(payload: dict[str, Any], env: dict[str, str], repo_root: Path) -> bool:
    instruments = funding_instruments(payload)
    if not instruments or not any(
        env.get(key) for key in ("MARKET_DATA_RCLONE_REMOTE", "MONTE_RCLONE_REMOTE", "MARKET_DATA_S3_BUCKET")
    ):
        return False
    from monte.signal_sampling.cloud_prefetch import (
        object_store_from_env,
        runner_with_env,
    )

    root = repo_root / (
        payload.get("funding_root")
        or env.get("MONTE_FUNDING_ROOT")
        or Path(payload["market_data_root"]).parent / "univ"
    )
    catalog = Path(env.get("MONTE_CATALOG_ROOT", root.parent / "catalog" / "univ"))
    store, fetch_env, temp = object_store_from_env(env=env, colo="univ")
    try:
        prefetch_range(
            instruments=instruments,
            start=payload["start_ns"],
            end=payload["end_ns"],
            market_data_root=root,
            catalog_root=catalog.parent / "univ",
            store=store,
            runner=runner_with_env(fetch_env),
        )
        return True
    finally:
        if temp is not None:
            temp.cleanup()
