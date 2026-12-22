from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from monte.market_data.colo import colo_root, sibling_catalog_root
from monte.signal_sampling.cloud_prefetch import (
    Runner,
    object_store_from_env,
    prefetch_market_data,
    runner_with_env,
)


def _prefetch_viewer_market_data(
    instruments: Sequence[str],
    *,
    start: int | str,
    end: int | str,
    env: dict[str, str],
    temp_root: Path,
    remote: str | None,
    catalog_root: str | Path | None,
    colo: str | None,
    channel: str,
    refresh_manifest: bool,
    rclone_bin: str,
    rclone_config_path: str | Path | None,
    runner: Runner | None,
) -> None:
    if colo is None:
        raise ValueError("source_from_cloud requires colo: whose recordings to fetch")
    market_data_root = env.get("MARKET_DATA_ROOT")
    if not market_data_root:
        raise ValueError(
            "source_from_cloud requires market_data_root or MARKET_DATA_ROOT"
        )
    catalog_root = Path(
        catalog_root
        or env.get("MARKET_DATA_CATALOG_ROOT")
        or sibling_catalog_root(market_data_root, colo)
    )
    # Manifest paths within a catalog identify the partition but omit the colo.
    if catalog_root.name != colo:
        catalog_root = colo_root(catalog_root, colo)
    store, fetch_env, _ = object_store_from_env(
        env=env,
        colo=colo,
        remote=remote,
        rclone_config_path=rclone_config_path,
        temp_root=temp_root,
    )
    prefetch_market_data(
        instruments=list(dict.fromkeys(instruments)),
        start=start,
        end=end,
        market_data_root=market_data_root,
        catalog_root=catalog_root,
        store=store,
        channel=channel,
        execute=True,
        refresh_manifest=refresh_manifest,
        rclone_bin=rclone_bin,
        runner=runner
        or runner_with_env(fetch_env, error_label="signal viewer cloud fetch"),
        segment_window_start=start,
        segment_window_end=end,
    )
