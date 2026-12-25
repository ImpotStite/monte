from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from monte._config import validate_feed_settings
from monte.market_data.catalog import MARKET_DIR_LAYOUTS, external_catalog_channel
from monte.market_data.colo import colo_root, sibling_catalog_root
from monte.market_data.sync import ObjectStore
from monte.signal_sampling.cloud_prefetch import (
    Runner,
    object_store_from_env,
    prefetch_market_data,
    runner_with_env,
)
from monte.signal_sampling.historical_dispatch import DEFAULT_CHANNEL, split_instrument


def _discover_external_channel(
    instrument: str, store: ObjectStore, rclone_bin: str, runner: Runner
) -> str:
    exchange, symbol = split_instrument(instrument)
    root = store.remote_path(store.catalog_prefix, exchange, symbol)
    listing = runner([rclone_bin, "lsf", "--dirs-only", root])
    channels = set()
    for directory in listing.stdout.splitlines():
        channel = directory.removesuffix("/")
        if exchange.lower() in MARKET_DIR_LAYOUTS:
            # Built-in venues reserve default for native recordings and
            # escape external default and external_* with one extra prefix.
            if channel == DEFAULT_CHANNEL:
                continue
            channel = channel.removeprefix("external_")
        channels.add(channel)
    if DEFAULT_CHANNEL in channels:
        return DEFAULT_CHANNEL
    if len(channels) == 1:
        return channels.pop()
    if not channels:
        raise ValueError(f"no external archive for {instrument} under {root}")
    raise ValueError(
        f"multiple external channels for {instrument} and no default channel, "
        f"set archive_channel to one of {sorted(channels)}"
    )


def _prefetch_viewer_market_data(
    instruments: Sequence[str],
    *,
    feed_settings: dict[str, dict[str, Any]],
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
    runner = runner or runner_with_env(fetch_env, error_label="signal viewer cloud fetch")
    by_channel: dict[str, list[str]] = {}
    for instrument in dict.fromkeys(instruments):
        settings = feed_settings.get(instrument, {})
        archive_channel = settings.get("archive_channel")
        if archive_channel is None and settings.get("archive_source") == "external":
            archive_channel = _discover_external_channel(instrument, store, rclone_bin, runner)
            # Pin the serialized trace spec so other cached channels cannot
            # change Rust's selection after the fetch.
            settings["archive_channel"] = archive_channel
            validate_feed_settings({instrument: settings})
        catalog_channel = channel
        if archive_channel is not None:
            exchange, _ = split_instrument(instrument)
            catalog_channel = external_catalog_channel(exchange, archive_channel)
        by_channel.setdefault(catalog_channel, []).append(instrument)
    for catalog_channel, channel_instruments in by_channel.items():
        prefetch_market_data(
            instruments=channel_instruments,
            start=start,
            end=end,
            market_data_root=market_data_root,
            catalog_root=catalog_root,
            store=store,
            channel=catalog_channel,
            execute=True,
            refresh_manifest=refresh_manifest,
            rclone_bin=rclone_bin,
            runner=runner,
            segment_window_start=start,
            segment_window_end=end,
        )
