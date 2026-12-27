"""Small parsing helpers shared by config and manifest readers."""

from __future__ import annotations

from collections.abc import Mapping
import json
import math
import re
from pathlib import Path
from typing import Any

FEED_SEEDING_MODES = ("default", "immediate", "wait_for_snapshot")
#: The longest silence limit a feed may set, a day, as Rust validates it.
MAX_FEED_SILENCE_SECONDS = 86_400

FEED_SETTINGS_KEYS = frozenset(
    {
        "archive_source",
        "archive_channel",
        "max_book_depth_bps",
        "seeding_mode",
        "trades_lead_the_book",
        "caps_book_depth",
        "requires_book",
        "max_feed_silence_seconds",
    }
)


def optional_str(value: Any) -> str | None:
    """`str(value)`, keeping `None` as `None`."""
    if value is None:
        return None
    return str(value)


def read_json(path: Path) -> Any:
    """Parse the UTF-8 JSON file at `path`."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def validate_feed_settings(
    feed_settings: Mapping[str, Mapping[str, Any]],
) -> None:
    """Validate `feed_settings` to match Rust `monte_config::FeedSettings`."""
    if not isinstance(feed_settings, Mapping):
        raise ValueError("feed_settings must be a mapping from instrument to settings")
    for instrument, settings in feed_settings.items():
        if not isinstance(instrument, str) or not instrument.strip():
            raise ValueError(
                f"feed_settings instrument key must be a non-empty string; got {instrument!r}"
            )
        owner = f"feed_settings.{instrument}"
        if not isinstance(settings, Mapping):
            raise ValueError(f"{owner} must be a mapping")
        unknown = sorted(
            key if isinstance(key, str) else repr(key)
            for key in settings
            if key not in FEED_SETTINGS_KEYS
        )
        if unknown:
            allowed = ", ".join(sorted(FEED_SETTINGS_KEYS))
            raise ValueError(
                f"{owner}: unknown field(s) {', '.join(unknown)}; expected one of {allowed}"
            )
        if "max_book_depth_bps" in settings and settings["max_book_depth_bps"] is not None:
            bps = settings["max_book_depth_bps"]
            if (
                isinstance(bps, bool)
                or not isinstance(bps, (int, float))
                or not math.isfinite(bps)
                or bps < 0
            ):
                raise ValueError(
                    f"{owner}.max_book_depth_bps: must be a non-negative finite number, "
                    "or 0 to keep every level"
                )
        seconds = settings.get("max_feed_silence_seconds")
        if seconds is not None and (
            isinstance(seconds, bool)
            or not isinstance(seconds, (int, float))
            or not 0 < seconds <= MAX_FEED_SILENCE_SECONDS
        ):
            raise ValueError(
                f"{owner}.max_feed_silence_seconds: must be a positive number of seconds, "
                f"at most {MAX_FEED_SILENCE_SECONDS}"
            )
        source = settings.get("archive_source")
        if source is not None and source not in ("native", "external"):
            raise ValueError(f"{owner}.archive_source: expected native or external")
        channel = settings.get("archive_channel")
        if channel is not None:
            if source == "native":
                raise ValueError(f"{owner}.archive_channel: incompatible with native archives")
            if (
                not isinstance(channel, str)
                or channel.startswith("_")
                or channel.endswith("_")
                or not re.fullmatch(r"[a-z0-9_-]+", channel)
            ):
                raise ValueError(f"{owner}.archive_channel: invalid channel token {channel!r}")
        if "seeding_mode" in settings and settings["seeding_mode"] is not None:
            mode = settings["seeding_mode"]
            if not isinstance(mode, str) or mode not in FEED_SEEDING_MODES:
                raise ValueError(
                    f"{owner}.seeding_mode: must be one of {', '.join(FEED_SEEDING_MODES)}; "
                    f"got {mode!r}"
                )
        for flag in ("trades_lead_the_book", "caps_book_depth", "requires_book"):
            if flag in settings and settings[flag] is not None:
                value = settings[flag]
                if not isinstance(value, bool):
                    raise ValueError(f"{owner}.{flag}: must be a boolean; got {value!r}")


def serialize_feed_settings(
    feed_settings: Mapping[str, Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Validate and serialize `feed_settings`, omitting explicit `None` fields."""
    validate_feed_settings(feed_settings)
    return {
        instrument: {key: value for key, value in settings.items() if value is not None}
        for instrument, settings in feed_settings.items()
    }
