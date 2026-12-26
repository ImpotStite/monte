"""Shared helpers for `monte.market_stats` jobs: UTC-day and instrument handling,
remote-execution CLI, SSH command building, and number formatting."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from typing import Callable, Sequence

from monte._subprocess import DEFAULT_SERVICE_USER, as_service_user, ssh_argv
from monte.market_data.colo import (
    DEFAULT_CATALOG_BASE,
    DEFAULT_MARKET_DATA_BASE,
    colo_root,
)

Runner = Callable[[list[str]], object]
UTC = timezone.utc
HOUR_NS = 60 * 60 * 1_000_000_000
DAY_HOURS = 24
DEFAULT_CHANNEL = "default"


def add_remote_args(parser: argparse.ArgumentParser, *, job_label: str) -> None:
    """Register the shared `--remote-*` and `--ssh-arg` flags on `parser`."""
    parser.add_argument(
        "--remote-host",
        help=f"SSH host on which to run the {job_label} job, e.g. hetzner",
    )
    parser.add_argument(
        "--remote-user",
        help="optional SSH user. Omit this when --remote-host is an SSH alias.",
    )
    parser.add_argument(
        "--remote-service-user",
        default=DEFAULT_SERVICE_USER,
        help="service user to run the remote command as via sudo -u (default: monte)",
    )
    parser.add_argument(
        "--remote-rclone-config",
        default="/etc/monte/rclone.conf",
        help="rclone config path on the remote host when --fetch is set",
    )
    parser.add_argument(
        "--remote-repo-path",
        default="/srv/monte",
        help="repo path on the remote host",
    )
    parser.add_argument(
        "--remote-python-bin",
        default="python3",
        help="Python executable to use on the remote host",
    )
    parser.add_argument(
        "--remote-signal-sampling-binary",
        default="target/release/signal_sampling",
        help="signal_sampling command/path to use on the remote host",
    )
    parser.add_argument(
        "--remote-market-data-root",
        help="remote market data root. Defaults to --market-data-root.",
    )
    parser.add_argument(
        "--remote-catalog-root",
        help="remote catalog root. Defaults to --catalog-root.",
    )
    parser.add_argument(
        "--ssh-arg",
        action="append",
        default=[],
        help="extra argument passed to ssh; may be repeated",
    )


def build_remote_stats_command(
    args: argparse.Namespace,
    day: date,
    *,
    script: str,
    extra_args: Sequence[str] = (),
    trailing_args: Sequence[str] = (),
) -> list[str]:
    """Build the SSH argv to run a market_stats script on a remote host as the
    configured service user."""
    target = str(args.remote_host)
    if args.remote_user:
        target = f"{args.remote_user}@{target}"
    remote_args = [
        str(args.remote_python_bin),
        script,
        "--date",
        day.isoformat(),
        "--market-data-root",
        str(args.remote_market_data_root or args.market_data_root),
        "--catalog-root",
        str(args.remote_catalog_root or args.catalog_root),
        "--signal-sampling-binary",
        str(args.remote_signal_sampling_binary),
        "--format",
        str(args.format),
        *extra_args,
    ]
    for instrument in args.instrument or []:
        remote_args.extend(["--instrument", instrument])
    if args.remote:
        remote_args.extend(["--remote", args.remote])
    remote_args.extend(["--colo", args.colo])
    if args.fetch:
        remote_args.append("--fetch")
    if args.refresh_manifest:
        remote_args.append("--refresh-manifest")
    remote_args.extend(trailing_args)

    env_parts: list[str] = []
    if args.fetch or args.refresh_manifest:
        rclone_config = getattr(args, "remote_rclone_config", "/etc/monte/rclone.conf")
        if rclone_config:
            env_parts.append(f"RCLONE_CONFIG={shlex.quote(str(rclone_config))}")
    env_parts.append("PYTHONPATH=src")
    remote_command = " ".join(
        [
            "cd",
            shlex.quote(str(args.remote_repo_path)),
            "&&",
            *env_parts,
            *[shlex.quote(str(part)) for part in remote_args],
        ]
    )
    raw_service_user = getattr(args, "remote_service_user", None)
    service_user = DEFAULT_SERVICE_USER if raw_service_user is None else raw_service_user
    return ssh_argv(
        target,
        as_service_user(remote_command, user=service_user),
        ssh_args=args.ssh_arg,
    )


def run_remote_command(
    command: list[str],
    *,
    output_path: str | Path | None,
    allow_partial: bool = False,
) -> int:
    """Run a remote market_stats SSH command, writing stdout to `output_path` or stdout."""
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    partial = allow_partial and result.returncode == 1 and bool(result.stdout)
    if result.returncode != 0 and not partial:
        if result.stdout:
            print(result.stdout, end="")
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        return result.returncode
    if partial and result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    if output_path:
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        Path(output_path).write_text(result.stdout, encoding="utf-8")
    else:
        print(result.stdout, end="")
    return result.returncode


def rounded_number(value: float, decimals: int | None) -> float | int:
    if decimals is None or decimals < 0:
        return value
    rounded = round(value, decimals)
    if decimals == 0:
        return int(rounded)
    return rounded


def rounded_optional(value: float | None, decimals: int | None) -> float | int | None:
    if value is None:
        return None
    return rounded_number(value, decimals)


def number_to_formatted_text(value: float, *, decimals: int | None) -> str:
    rounded = rounded_number(value, decimals)
    if isinstance(rounded, int):
        return str(rounded)
    if decimals is not None and decimals >= 0:
        return f"{rounded:.{decimals}f}"
    return f"{rounded:.12g}"


def optional_number_to_text(value: float | None, *, decimals: int | None) -> str:
    if value is None:
        return ""
    return number_to_formatted_text(value, decimals=decimals)


def discover_instruments(
    catalog_root: Path | None,
    day: date,
    *,
    channel: str,
) -> list[str]:
    if catalog_root is None:
        return []
    date_text = day.isoformat()
    instruments: list[str] = []
    for manifest_path in sorted(catalog_root.glob(f"*/*/{channel}/{date_text}/manifest.json")):
        try:
            with manifest_path.open(encoding="utf-8") as handle:
                manifest = json.load(handle)
        except (OSError, json.JSONDecodeError):
            continue
        instrument_id = manifest.get("instrument_id")
        if isinstance(instrument_id, str) and instrument_id:
            instruments.append(normalize_instrument(instrument_id))
            continue
        parts = manifest_path.parts
        if len(parts) >= 5:
            instruments.append(normalize_instrument(f"{parts[-5]}.{parts[-4]}"))
    return sorted(dict.fromkeys(instruments))


def parse_date_arg(value: str | None) -> date:
    if value is None:
        return datetime.now(UTC).date() - timedelta(days=1)
    return date.fromisoformat(value)


def day_start_ns(day: date) -> int:
    return int(datetime.combine(day, time.min, tzinfo=UTC).timestamp() * 1_000_000_000)


def ns_to_iso(timestamp_ns: int) -> str:
    dt = datetime.fromtimestamp(timestamp_ns / 1_000_000_000, UTC)
    return dt.isoformat().replace("+00:00", "Z")


def hour_start_iso(day: date, hour: int) -> str:
    return ns_to_iso(day_start_ns(day) + hour * HOUR_NS)


def normalize_instrument(value: str) -> str:
    value = value.strip().upper()
    if "." not in value:
        raise ValueError(f"instrument must include exchange prefix: {value}")
    return value


def safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)


def float_to_text(value: float, *, volume_decimals: int | None) -> str:
    return number_to_formatted_text(value, decimals=volume_decimals)


def default_market_data_root(colo: str) -> str:
    return os.environ.get("MARKET_DATA_ROOT") or str(colo_root(DEFAULT_MARKET_DATA_BASE, colo))


def default_catalog_root(colo: str) -> str:
    return os.environ.get("CATALOG_ROOT") or str(colo_root(DEFAULT_CATALOG_BASE, colo))
