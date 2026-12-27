"""Generate one universal funding collector from the host recorder lists."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from monte.market_data.funding import FUNDING_VENUES, OPEN_PREFIX, snapshot_name

from . import funding_health, recorded_instruments

if TYPE_CHECKING:
    from .services import DeploymentConfig


REGISTRY = "univ/funding-registrations/v1"


def _venue(binary: str) -> str:
    name = binary.removesuffix("_recorder").upper()
    return "AFPERPS" if name == "AFTERMATH_PERPS" else name


def _contents(markets: set[tuple[str, str]]) -> str:
    return recorded_instruments.file_contents(
        tuple({"venue": venue, "native": native} for venue, native in sorted(markets))
    )


def registered_markets(sources: list[tuple[str, Path]]) -> str:
    """Read only the installed files still assigned to recorder units."""
    markets = set()
    for binary, path in sources:
        venue = _venue(binary)
        if venue not in FUNDING_VENUES:
            continue
        items = json.loads(path.read_text(encoding="utf-8"))["instruments"]
        for item in recorded_instruments.parse_instruments(path.stem, binary, items):
            native = _perp_native(venue, item)
            if native is not None:
                markets.add((venue, native))
    return _contents(markets)


def _perp_native(venue: str, item: dict) -> str | None:
    if venue == "AFPERPS":
        return item["clearing_house_id"].lower()
    if venue == "HELLOTRADE":
        return item["native_id"]
    if venue == "HYPERLIQUID":
        coin = item["coin"]
        return coin if not coin.startswith(("@", "#")) and "/" not in coin else None
    if venue == "LIGHTER":
        # Perpetual and spot IDs overlap in range. The collector resolves
        # the type from orderBooks before requesting funding history.
        return str(item["market_index"])
    if venue == "ATLAS":
        return str(item["market_id"]) if item["market_id"] >= 1 << 32 else None
    if venue == "OKX":
        return item["inst_id"] if item["inst_id"].endswith("-SWAP") else None
    if venue == "CDC":
        return item["instrument_name"] if item["instrument_name"].endswith("-PERP") else None
    if venue == "EXTENDED":
        return item["market"] if not item["market"].endswith("SPOT-USD") else None
    if venue in {"QFEX", "TRAVIX"}:
        return item["symbol"]
    if venue == "KALSHI":
        return item["ticker"] if item["category"] == "perp" else None
    category = "linear" if venue == "BYBIT" else "perp"
    return item["symbol"] if item["category"] == category else None


def publish_lines(config: DeploymentConfig) -> list[str]:
    """Publish before the normal upload, even when the final perp was removed."""
    if config.colo == "univ" and not config.recorders:
        return []
    command = [
        config.python_bin,
        "-m",
        "monte.deployment.funding",
        "publish",
        "--rclone-bin",
        config.rclone_bin,
        "--publisher",
        config.colo,
    ]
    for recorder in config.recorders:
        if _venue(recorder.binary) in FUNDING_VENUES:
            command.extend(
                [
                    "--source",
                    recorder.binary,
                    recorded_instruments.env_value(config.recorded_instruments_dir, recorder.name),
                ]
            )
    return [
        f'{shlex.join(command)} --remote "$REMOTE" || '
        'echo "funding registration upload failed, retaining previous registrations" >&2'
    ]


def refresh(rclone: str, registry: str, output: Path) -> None:
    """Replace the input only after downloading and validating all host lists."""
    with TemporaryDirectory(dir=output.parent) as tmp:
        subprocess.run([rclone, "copy", registry, tmp, "--max-depth", "1", "--include", "*.json"], check=True)
        files = list(Path(tmp).glob("*.json"))
        if not files:
            raise ValueError(f"no recorder registrations under {registry}")
        markets = set()
        for path in files:
            items = json.loads(path.read_text(encoding="utf-8"))["instruments"]
            if not isinstance(items, list):
                raise ValueError(f"invalid funding registrations in {path.name}")
            for item in items:
                venue, native = item["venue"], item["native"]
                if venue not in FUNDING_VENUES or not isinstance(native, str) or not native:
                    raise ValueError(f"invalid funding market in {path.name}")
                markets.add((venue, native))
        merged = Path(tmp) / "merged.tmp"
        merged.write_text(_contents(markets), encoding="utf-8")
        merged.replace(output)


def collect(binary: str, rclone: str, remote: str, status_path: Path) -> None:
    from monte.market_data.sync import ObjectStore

    destination = ObjectStore.for_colo(remote, "univ").remote_path(OPEN_PREFIX)
    reports = []
    failed = True
    try:
        result = subprocess.run([binary], stdout=subprocess.PIPE, text=True)
        reports = [json.loads(line) for line in result.stdout.splitlines()]
        # Publish successful markets even if another venue was unavailable.
        with TemporaryDirectory() as tmp:
            for report in reports:
                if report["snapshot"]:
                    shutil.copyfile(report["snapshot"], Path(tmp) / snapshot_name(report["instrument"]))
            if any(Path(tmp).iterdir()):
                subprocess.run(
                    [rclone, "copy", tmp, destination, "--ignore-times"],
                    check=True,
                )
        result.check_returncode()
        failed = False
    finally:
        now = time.time_ns()
        status = funding_health.update_status(status_path, reports, failed, now)
        for error in funding_health.issues(status, now):
            print(f"<3>{error}", file=sys.stderr)
        if older := funding_health.older_gaps(status, now):
            print(f"<6>{older}", file=sys.stderr)
    if status["unavailable"]:
        raise SystemExit("incomplete current funding coverage")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("publish", "refresh", "collect", "check"))
    parser.add_argument("--remote", default=os.environ.get("MONTE_RCLONE_REMOTE"))
    parser.add_argument("--rclone-bin", default="rclone")
    parser.add_argument("--binary", default="target/release/funding_sync")
    parser.add_argument("--publisher")
    parser.add_argument("--source", nargs=2, action="append", default=[])
    args = parser.parse_args()
    if args.action == "check":
        return funding_health.check()
    if not args.remote:
        parser.error("set MONTE_RCLONE_REMOTE or --remote")
    registry = f"{args.remote.rstrip('/')}/{REGISTRY}"
    if args.action == "collect":
        collect(args.binary, args.rclone_bin, args.remote, funding_health.STATUS)
    elif args.action == "publish":
        if not args.publisher:
            parser.error("publish requires --publisher")
        payload = registered_markets([(binary, Path(path)) for binary, path in args.source])
        key = f"{args.publisher}-{socket.gethostname()}.json"
        subprocess.run(
            [args.rclone_bin, "rcat", f"{registry}/{key}"], input=payload, text=True, check=True, timeout=60
        )
    else:
        try:
            refresh(args.rclone_bin, registry, Path(os.environ["MARKET_DATA_RECORDED_INSTRUMENTS"]))
        except Exception:
            if os.environ.get("STATE_DIRECTORY"):
                funding_health.update_status(funding_health.STATUS, [], True, time.time_ns())
            raise


def generate(config: DeploymentConfig, output: Path) -> list[Path]:
    if not config.funding_sync:
        return []
    if config.colo != "univ":
        raise ValueError("funding_sync requires colo univ")

    def command(action: str) -> str:
        args = [
            config.python_bin,
            "-m",
            "monte.deployment.funding",
            action,
            "--rclone-bin",
            config.rclone_bin,
        ]
        if config.rclone_remote:
            args.extend(["--remote", config.rclone_remote])
        return shlex.join(args)

    service = output / "systemd/monte-funding-sync.service"
    timer = service.with_suffix(".timer")
    service.write_text(
        f"""[Unit]
Description=Collect settled perpetual funding rates
Wants=network-online.target
After=network-online.target

[Service]
Type=oneshot
User={config.user}
Group={config.group}
WorkingDirectory={config.repo_path}
Environment=MARKET_DATA_ROOT={config.market_data_root}
EnvironmentFile={config.env_file}
Environment=PYTHONPATH={config.repo_path}/src
RuntimeDirectory=monte-funding-sync
StateDirectory=monte-funding-sync
Environment=MARKET_DATA_RECORDED_INSTRUMENTS=/run/monte-funding-sync/funding-sync.json
Environment=MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}
ExecStartPre={command("refresh")}
ExecStart={command("collect")}
TimeoutStartSec=12h
""",
        encoding="utf-8",
    )
    timer.write_text(
        """[Unit]
Description=Sync funding twenty minutes after each UTC hour

[Timer]
OnCalendar=*-*-* *:20:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
""",
        encoding="utf-8",
    )
    # Run independently so a stopped or stuck sync also produces a failure.
    health = service.with_name("monte-funding-health.service")
    health_timer = health.with_suffix(".timer")
    health.write_text(
        f"""[Unit]
Description=Check perpetual funding coverage and collection freshness

[Service]
Type=oneshot
User={config.user}
Group={config.group}
WorkingDirectory={config.repo_path}
Environment=PYTHONPATH={config.repo_path}/src
ExecStart={shlex.join([config.python_bin, "-m", "monte.deployment.funding", "check"])}
SyslogLevel=err
""",
        encoding="utf-8",
    )
    health_timer.write_text(
        """[Unit]
Description=Check the hourly funding sync

[Timer]
OnCalendar=*-*-* *:35:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
""",
        encoding="utf-8",
    )
    return [service, timer, health, health_timer]


if __name__ == "__main__":
    main()
