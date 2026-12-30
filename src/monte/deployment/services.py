from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
from pathlib import PurePosixPath
import re
import shlex
from typing import Any

from . import funding, recorded_instruments
from .recorded_instruments import (
    DEFAULT_RECORDED_INSTRUMENTS_DIR,
    RECORDED_INSTRUMENTS_ENV,
    native_category_errors,
    parse_instruments,
)
from .market_stats_job import (
    DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV,
    DEFAULT_MARKET_DATA_SEGMENTS_TABLE,
    DEFAULT_MARKET_STATS_DATABASE_URL_ENV,
    MARKET_STATS_JOB_MODES,
    MarketStatsJob,
    market_stats_job_errors,
    market_stats_job_from_dict,
    with_market_stats_job_mode,
    write_market_stats_job,
)
from .cpu_weights import (
    BACKGROUND_CPU_WEIGHT,
    RECORDER_CPU_WEIGHT,
    cpu_weight_line,
    write_cpu_weight_dropins,
)
from . import cpu_isolation, direct_socket, direct_waker, segment_compaction
from .cpu_isolation import CpuIsolation
from .direct_waker import DirectWaker
from .segment_compaction import SegmentCompaction
from .spool_ingest import generate_spool_ingest
from monte._config import optional_str as _optional_str
from monte._recorder import RECORDER_SOURCE, recorder_command, recorder_names
from monte.deployment import control_repo
from monte.market_data import colo as colo_layout
from monte.market_data.colo import (
    DEFAULT_CATALOG_BASE as DEFAULT_CATALOG_ROOT,
    DEFAULT_MARKET_DATA_BASE as DEFAULT_MARKET_DATA_ROOT,
    colo_root,
    require_colo,
    require_listed_colo,
)

JsonObject = dict[str, Any]
DEFAULT_USER = "monte"
DEFAULT_GROUP = "monte"
DEFAULT_ENV_FILE = "/etc/monte/monte.env"
DEFAULT_SEGMENT_SPOOL_ROOT = "/data/monte-segment-spool"
DEFAULT_DIAGNOSTIC_SPOOL_ROOT = "/data/monte-diagnostic-spool"
DEFAULT_SYNC_INTERVAL = "5min"
DEFAULT_MANIFEST_EXPORT_ON_CALENDAR = "*-*-* 00:45:00 UTC"
DEFAULT_AVRO_CODEC = "zstandard"
DEFAULT_VIEWER_BIND = "127.0.0.1:8787"
DEFAULT_VIEWER_NATS_URL = "nats://127.0.0.1:4222"
DEFAULT_VIEWER_SUBJECTS = ("md.*.*.*",)
WALLET_LOCK_DIR = "/run/monte-wallets"
WALLET_LOCK_TMPFILES_NAME = "monte-wallets.conf"


@dataclass(frozen=True)
class RecorderService:
    name: str
    binary: str
    extra_env: dict[str, str] | None = None
    # Recorded instruments: instrument IDs, or native-ID objects for a
    # recorder that resolves its own markets. Never empty once parsed.
    instruments: tuple[Any, ...] = ()
    # The isolated core its feed thread busy polls on: see `cpu_isolation`.
    busy_poll_cpu: int | None = None
    # Serves strategies on this host through shared memory: see `direct_socket`.
    direct_socket: bool = False
    # MiB of memory for each subject it serves there; None for its default.
    direct_ring_mib: int | None = None
    # The same for single instruments, by instrument ID.
    direct_ring_mib_overrides: dict[str, int] | None = None

    @property
    def unit_name(self) -> str:
        return f"monte-recorder-{self.name}.service"


VIEWER_MEMORY_MAX = "2G"


@dataclass(frozen=True)
class ViewerService:
    """The browser viewer. It reads NATS, serves HTTP, and sends strategy
    controls (mode, drawdown limits, high-water mark reset) to running strategy
    processes, so it is not read-only unless ``read_only`` is set. It places no
    orders and can be restarted on its own."""

    enabled: bool = False
    bind: str = DEFAULT_VIEWER_BIND
    nats_url: str = DEFAULT_VIEWER_NATS_URL
    subjects: tuple[str, ...] = DEFAULT_VIEWER_SUBJECTS
    # Empty leaves `LIVE_VIEWER_STRATEGY_SUBJECTS` unset, so the binary's
    # own defaults apply. Pinning the list here means a subject added in a later
    # release is silently not subscribed.
    strategy_subjects: tuple[str, ...] = ()
    book_depth: int | None = None
    allowed_origins: tuple[str, ...] = ()
    read_only: bool = False

    @property
    def unit_name(self) -> str:
        return "monte-live-viewer.service"


@dataclass(frozen=True)
class DeploymentConfig:
    """One host's services config.

    The config file's ``market_data_root`` and ``catalog_root`` are bases
    (``market_data_base``, ``catalog_base``); the host records into and reads
    its colo's trees under them (``market_data_root``, ``catalog_root``).
    """

    repo_path: str
    colo: str
    user: str = DEFAULT_USER
    group: str = DEFAULT_GROUP
    env_file: str = DEFAULT_ENV_FILE
    market_data_base: str = DEFAULT_MARKET_DATA_ROOT
    catalog_base: str = DEFAULT_CATALOG_ROOT
    segment_spool_root: str = DEFAULT_SEGMENT_SPOOL_ROOT
    diagnostic_spool_root: str = DEFAULT_DIAGNOSTIC_SPOOL_ROOT
    recorded_instruments_dir: str = DEFAULT_RECORDED_INSTRUMENTS_DIR
    avro_codec: str = DEFAULT_AVRO_CODEC
    rclone_remote: str | None = None
    rclone_config_path: str | None = None
    sync_interval: str = DEFAULT_SYNC_INTERVAL
    manifest_export_on_calendar: str = DEFAULT_MANIFEST_EXPORT_ON_CALENDAR
    python_bin: str = "python3"
    rclone_bin: str = "rclone"
    recorders: tuple[RecorderService, ...] = ()
    funding_sync: bool = False
    market_stats_job: MarketStatsJob = MarketStatsJob()
    viewer_service: ViewerService = ViewerService()
    segment_compaction: SegmentCompaction = SegmentCompaction()
    cpu_isolation: CpuIsolation = CpuIsolation()
    direct_waker: DirectWaker = DirectWaker()

    @property
    def market_data_root(self) -> str:
        return str(colo_root(self.market_data_base, self.colo))

    @property
    def catalog_root(self) -> str:
        return str(colo_root(self.catalog_base, self.colo))

    @property
    def data_prefix(self) -> str:
        return colo_layout.data_prefix(self.colo)

    @property
    def catalog_prefix(self) -> str:
        return colo_layout.catalog_prefix(self.colo)

    @classmethod
    def from_file(cls, path: str | Path) -> "DeploymentConfig":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_dict(json.load(handle))

    @classmethod
    def from_dict(cls, data: JsonObject) -> "DeploymentConfig":
        if not isinstance(data, dict):
            raise ValueError("deployment config must be a JSON object")
        repo_path = data.get("repo_path")
        if not isinstance(repo_path, str) or not repo_path:
            raise ValueError("repo_path is required")
        if "capture_services" in data:
            raise ValueError("capture_services was renamed to recorders")
        for key in ("data_prefix", "catalog_prefix"):
            if key in data:
                raise ValueError(f"{key} is derived from colo; remove it")
        colo = require_colo(data.get("colo"))
        enabled = data.get("funding_sync", False)
        if not isinstance(enabled, bool) or (enabled and colo != "univ"):
            raise ValueError("funding_sync must be a boolean enabled only on a univ host")

        return cls(
            repo_path=repo_path,
            colo=colo,
            funding_sync=enabled,
            user=str(data.get("user", DEFAULT_USER)),
            group=str(data.get("group", DEFAULT_GROUP)),
            env_file=str(data.get("env_file", DEFAULT_ENV_FILE)),
            market_data_base=str(data.get("market_data_root", DEFAULT_MARKET_DATA_ROOT)),
            catalog_base=str(data.get("catalog_root", DEFAULT_CATALOG_ROOT)),
            diagnostic_spool_root=str(
                data.get("diagnostic_spool_root", DEFAULT_DIAGNOSTIC_SPOOL_ROOT)
            ),
            segment_spool_root=str(
                data.get("segment_spool_root", DEFAULT_SEGMENT_SPOOL_ROOT)
            ),
            recorded_instruments_dir=str(
                data.get("recorded_instruments_dir", DEFAULT_RECORDED_INSTRUMENTS_DIR)
            ),
            avro_codec=str(data.get("avro_codec", DEFAULT_AVRO_CODEC)),
            rclone_remote=_optional_str(data.get("rclone_remote")),
            rclone_config_path=_optional_str(data.get("rclone_config_path")),
            sync_interval=str(data.get("sync_interval", DEFAULT_SYNC_INTERVAL)),
            manifest_export_on_calendar=str(
                data.get(
                    "manifest_export_on_calendar",
                    DEFAULT_MANIFEST_EXPORT_ON_CALENDAR,
                )
            ),
            python_bin=str(data.get("python_bin", "python3")),
            rclone_bin=str(data.get("rclone_bin", "rclone")),
            recorders=tuple(
                _recorder_service_from_dict(item)
                for item in data.get("recorders", [])
            ),
            market_stats_job=market_stats_job_from_dict(data.get("market_stats_job")),
            segment_compaction=SegmentCompaction.from_dict(data.get("segment_compaction")),
            cpu_isolation=CpuIsolation.from_dict(data.get("cpu_isolation")),
            direct_waker=DirectWaker.from_dict(data.get("direct_waker")),
            viewer_service=_viewer_service_from_dict(data.get("viewer_service")),
        )


def generate_deployment(config: DeploymentConfig, output_dir: str | Path) -> list[Path]:
    output_dir = Path(output_dir)
    systemd_dir = output_dir / "systemd"
    bin_dir = output_dir / "bin"
    env_dir = output_dir / "etc"
    systemd_dir.mkdir(parents=True, exist_ok=True)
    bin_dir.mkdir(parents=True, exist_ok=True)
    env_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    for service in config.recorders:
        path = systemd_dir / service.unit_name
        path.write_text(recorder_unit(config, service), encoding="utf-8")
        written.append(path)
        instruments_dir = output_dir / recorded_instruments.BUNDLE_DIR
        instruments_dir.mkdir(parents=True, exist_ok=True)
        instruments_path = instruments_dir / recorded_instruments.file_name(service.name)
        instruments_path.write_text(
            recorded_instruments.file_contents(service.instruments), encoding="utf-8"
        )
        written.append(instruments_path)

    written.extend(funding.generate(config, output_dir))
    written.extend(generate_spool_ingest(config, output_dir))

    upload_script = bin_dir / "monte-catalog-upload.sh"
    upload_script.write_text(catalog_upload_script(config), encoding="utf-8")
    upload_script.chmod(0o755)
    written.append(upload_script)

    service_path = systemd_dir / "monte-catalog-upload.service"
    service_path.write_text(catalog_upload_unit(config), encoding="utf-8")
    written.append(service_path)

    timer_path = systemd_dir / "monte-catalog-upload.timer"
    timer_path.write_text(catalog_upload_timer(config), encoding="utf-8")
    written.append(timer_path)

    manifest_script = bin_dir / "monte-manifest-export.sh"
    manifest_script.write_text(manifest_export_script(config), encoding="utf-8")
    manifest_script.chmod(0o755)
    written.append(manifest_script)

    manifest_service = systemd_dir / "monte-manifest-export.service"
    manifest_service.write_text(manifest_export_unit(config), encoding="utf-8")
    written.append(manifest_service)

    manifest_timer = systemd_dir / "monte-manifest-export.timer"
    manifest_timer.write_text(manifest_export_timer(config), encoding="utf-8")
    written.append(manifest_timer)

    written.extend(
        write_market_stats_job(
            config, bin_dir=bin_dir, systemd_dir=systemd_dir, env_dir=env_dir
        )
    )

    written.extend(write_cpu_weight_dropins(systemd_dir))
    written.extend(cpu_isolation.write_dropins(config, systemd_dir))
    written.extend(segment_compaction.write_compactor_unit(config, systemd_dir))
    written.extend(direct_waker.write_waker_unit(config, systemd_dir))

    if config.viewer_service.enabled:
        viewer_path = systemd_dir / config.viewer_service.unit_name
        viewer_path.write_text(viewer_unit(config), encoding="utf-8")
        written.append(viewer_path)

    env_path = env_dir / "monte.env.example"
    env_path.write_text(env_example(config), encoding="utf-8")
    written.append(env_path)

    tmpfiles_dir = env_dir / "tmpfiles.d"
    tmpfiles_dir.mkdir(parents=True, exist_ok=True)
    tmpfiles_path = tmpfiles_dir / WALLET_LOCK_TMPFILES_NAME
    tmpfiles_path.write_text(wallet_lock_tmpfiles(config), encoding="utf-8")
    written.append(tmpfiles_path)

    readme_path = output_dir / "README.md"
    readme_path.write_text(bundle_readme(config), encoding="utf-8")
    written.append(readme_path)

    return written


def colo_errors(config: DeploymentConfig, colos_path: str | Path) -> list[str]:
    """The colos the config names that the colos file does not list."""
    errors: list[str] = []
    named = [("colo", config.colo)]
    if config.market_stats_job.colo is not None:
        named.append(("market_stats_job.colo", config.market_stats_job.colo))
    for key, colo in named:
        try:
            require_listed_colo(colo, colos_path)
        except ValueError as error:
            errors.append(f"{key}: {error}")
    return errors


def validate_deployment(
    config: DeploymentConfig,
    *,
    repo_root: str | Path,
) -> list[str]:
    repo_root = Path(repo_root)
    errors: list[str] = []

    if config.rclone_remote is not None and ":" not in config.rclone_remote:
        errors.append("rclone_remote should have shape REMOTE:BUCKET_OR_PATH")
    if not PurePosixPath(config.recorded_instruments_dir).is_absolute():
        errors.append("recorded_instruments_dir must be absolute")
    if config.rclone_config_path is not None and not Path(config.rclone_config_path).is_absolute():
        errors.append("rclone_config_path must be absolute when set")
    errors.extend(market_stats_job_errors(config))
    errors.extend(segment_compaction.errors(config))
    errors.extend(cpu_isolation.errors(config))
    errors.extend(direct_socket.errors(config))
    errors.extend(direct_waker.errors(config))

    if config.viewer_service.enabled:
        viewer = config.viewer_service
        if not viewer.subjects:
            errors.append("viewer_service.subjects must list at least one subject")
        if ":" not in viewer.bind:
            errors.append("viewer_service.bind should have shape HOST:PORT")
        # Setting this replaces the binary's defaults outright, so a list that
        # omits the log subject silently disables the per-strategy log.
        if viewer.strategy_subjects and not any(
            subject.endswith(".log") for subject in viewer.strategy_subjects
        ):
            errors.append(
                "viewer_service.strategy_subjects overrides the defaults and must "
                "include a strategy log subject such as strategy.*.log"
            )
        if viewer.book_depth is not None and viewer.book_depth <= 0:
            errors.append("viewer_service.book_depth must be positive")

    try:
        runnable = recorder_names(repo_root)
    except OSError as exc:
        errors.append(f"cannot read the recorder list; is repo_root a full checkout? {exc}")
        runnable = None
    seen_units: set[str] = set()
    single_writers: dict[str, str] = {}
    seen_categories: dict[tuple[str, str], str] = {}
    for service in config.recorders:
        if service.unit_name in seen_units:
            errors.append(f"duplicate recorder unit {service.unit_name}")
        seen_units.add(service.unit_name)

        # Venues that cap active streams per WebSocket connection.
        capped_venue = {
            # Two streams, and a third while a book seeds or refills.
            "arcus_recorder": ("Arcus", 33, "three"),
            "aster_recorder": ("Aster", 100, "two"),
            "bullet_recorder": ("Bullet", 500, "two"),
            "gum_recorder": ("Gum", 100, "two"),
        }.get(service.binary)
        if capped_venue is not None:
            venue_label, max_markets, streams = capped_venue
            if len(service.instruments) > max_markets:
                errors.append(
                    f"{service.name} exceeds the {venue_label} limit of {max_markets} markets "
                    f"({streams} streams per market)."
                )

        venue = {
            "arcus_recorder": "ARCUS",
            "aster_recorder": "ASTER",
            "bullet_recorder": "BULLET",
            "bulk_recorder": "BULK",
            "gum_recorder": "GUM",
            "pendle_lob_recorder": "PENDLELOB",
            "kraken_futures_recorder": "KRAKEN",
        }.get(service.binary)
        if venue is not None:
            if venue in single_writers:
                errors.append(
                    f"{single_writers[venue]} and {service.name} both record {venue}. "
                    "Combine their instruments in one unit."
                )
            single_writers[venue] = service.name

        category_recorder = CATEGORY_RECORDERS.get(service.binary)
        if category_recorder is not None:
            category = (service.extra_env or {})[category_recorder[0]]
            category_key = category
            if service.binary == "databento_recorder":
                schema = _resolve_databento_schema(category, (service.extra_env or {}).get("DATABENTO_SCHEMA"))
                category_key = f"{category}:{schema}"
            other = seen_categories.setdefault((service.binary, category_key), service.name)
            if other != service.name:
                errors.append(
                    f"{service.name} and {other} both record {service.binary} {category_key}"
                )
            errors.extend(
                native_category_errors(
                    service.name, service.binary, service.instruments, category
                )
            )

        if runnable is not None and service.binary not in runnable:
            errors.append(f"{service.name}: {service.binary} is not a recorder in {RECORDER_SOURCE}")

    return errors


_ACCOUNT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]*")


def wallet_lock_tmpfiles(config: DeploymentConfig) -> str:
    """systemd-tmpfiles.d entry provisioning the wallet lock directory at boot."""
    for field, value in (("user", config.user), ("group", config.group)):
        if not _ACCOUNT_NAME.fullmatch(value):
            raise ValueError(
                f"invalid {field} {value!r} for {WALLET_LOCK_TMPFILES_NAME}: "
                f"must match {_ACCOUNT_NAME.pattern}"
            )
    return f"d {WALLET_LOCK_DIR} 0700 {config.user} {config.group} -\n"


def recorder_unit(config: DeploymentConfig, service: RecorderService) -> str:
    # Lighter applies websocket client-message limits per address over a
    # one-minute window. A full window prevents a rejected connection from
    # refreshing that limit in a tight restart loop.
    restart_seconds = 65 if service.binary == "lighter_recorder" else 5
    lines = [
        "[Unit]",
        f"Description=monte market data recording ({service.name})",
        "Wants=network-online.target",
        "After=network-online.target",
        "",
        "[Service]",
        f"User={config.user}",
        f"Group={config.group}",
        "UMask=0077",
        f"WorkingDirectory={config.repo_path}",
        f"EnvironmentFile={config.env_file}",
        f"Environment=MARKET_DATA_ROOT={config.market_data_root}",
        *segment_compaction.recorder_env(config),
        f"Environment=MARKET_DATA_DIAGNOSTIC_SPOOL={config.diagnostic_spool_root}",
        f"Environment=AVRO_CODEC={config.avro_codec}",
    ]
    lines.append(
        f"Environment={RECORDED_INSTRUMENTS_ENV}="
        + recorded_instruments.env_value(config.recorded_instruments_dir, service.name)
    )
    for key, value in sorted((service.extra_env or {}).items()):
        lines.append(f"Environment={key}={value}")
    lines.extend(cpu_isolation.recorder_lines(config, service))
    lines.extend(direct_socket.recorder_lines(service))
    lines.extend(direct_waker.recorder_lines(config, service))
    lines.extend(
        [
            f"ExecStart={config.repo_path}/target/release/{' '.join(recorder_command(service.binary))}",
            "Restart=always",
            f"RestartSec={restart_seconds}",
            "KillSignal=SIGINT",
            "TimeoutStopSec=60",
            "LimitNOFILE=1048576",
            cpu_weight_line(RECORDER_CPU_WEIGHT),
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )
    return "\n".join(lines)


def viewer_unit(config: DeploymentConfig) -> str:
    viewer = config.viewer_service
    lines = [
        "[Unit]",
        "Description=monte realtime LiveViewer",
        "Wants=network-online.target nats-server.service",
        "After=network-online.target nats-server.service",
        "",
        "[Service]",
        f"User={config.user}",
        f"Group={config.group}",
        f"WorkingDirectory={config.repo_path}",
        f"EnvironmentFile={config.env_file}",
        f"Environment=NATS_URL={viewer.nats_url}",
        f"Environment=LIVE_VIEWER_BIND={viewer.bind}",
        f"Environment=LIVE_VIEWER_SUBJECTS={','.join(viewer.subjects)}",
    ]
    if viewer.strategy_subjects:
        lines.append(
            "Environment=LIVE_VIEWER_STRATEGY_SUBJECTS="
            f"{','.join(viewer.strategy_subjects)}"
        )
    if viewer.book_depth is not None:
        lines.append(f"Environment=LIVE_VIEWER_BOOK_DEPTH={viewer.book_depth}")
    if viewer.allowed_origins:
        lines.append(
            "Environment=LIVE_VIEWER_ALLOWED_ORIGINS="
            f"{','.join(viewer.allowed_origins)}"
        )
    if viewer.read_only:
        lines.append("Environment=LIVE_VIEWER_READ_ONLY=true")
    exec_start = f"{config.repo_path}/target/release/live_viewer"
    if viewer.read_only:
        # systemd applies EnvironmentFile= after Environment=, so the CLI flag
        # ensures a stale value in monte.env cannot silently re-enable control.
        exec_start += " --read-only"
    lines.extend(
        [
            f"ExecStart={exec_start}",
            "Restart=always",
            "RestartSec=5",
            "KillSignal=SIGINT",
            "TimeoutStopSec=30",
            "LimitNOFILE=1048576",
            # The viewer shares a host with the recorders. Past this it is
            # restarted on its own rather than pushing the host into a global
            # OOM that could kill a recorder.
            f"MemoryMax={VIEWER_MEMORY_MAX}",
            cpu_weight_line(BACKGROUND_CPU_WEIGHT),
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )
    return "\n".join(lines)


def catalog_upload_script(config: DeploymentConfig) -> str:
    if not config.rclone_remote:
        remote_note = "REMOTE=${MONTE_RCLONE_REMOTE:?set MONTE_RCLONE_REMOTE}"
    else:
        remote_note = f"REMOTE={shlex.quote(config.rclone_remote)}"
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            remote_note,
            *funding.publish_lines(config),
            "",
            f'if [ -n "${{{DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}:-}}" ]; then',
            f"  {shlex.quote(config.python_bin)} scripts/market_data/sync.py upload-db \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --remote "$REMOTE" \\',
            f"    --colo {shlex.quote(config.colo)} \\",
            f"    --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)} \\",
            f"    --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "    --verify-local-sha256 \\",
            "    --execute",
            "else",
            f"  {shlex.quote(config.python_bin)} scripts/market_data/catalog.py build \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$CATALOG_ROOT" \\',
            "    --closed-only",
            "",
            f"  {shlex.quote(config.python_bin)} scripts/market_data/sync.py upload \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$CATALOG_ROOT" \\',
            '    --remote "$REMOTE" \\',
            f"    --colo {shlex.quote(config.colo)} \\",
            f"    --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "    --manifest-first \\",
            "    --execute",
            "fi",
            "",
        ]
    )


def catalog_upload_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=monte market data catalog and object-storage upload",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            "ExecStart=/opt/monte/bin/monte-catalog-upload.sh",
            "TimeoutStartSec=6h",
            cpu_weight_line(BACKGROUND_CPU_WEIGHT),
            "",
        ]
    )


def manifest_export_script(config: DeploymentConfig) -> str:
    if not config.rclone_remote:
        remote_note = "REMOTE=${MONTE_RCLONE_REMOTE:?set MONTE_RCLONE_REMOTE}"
    else:
        remote_note = f"REMOTE={shlex.quote(config.rclone_remote)}"
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            remote_note,
            "# Files can be indexed after the day's export has run, and backfills add",
            "# older days. A week also covers runs that failed.",
            "DAYS=(--updated-days 7)",
            'if [ -n "${MONTE_MANIFEST_DATE:-}" ]; then DAYS=(--date "$MONTE_MANIFEST_DATE"); fi',
            "",
            f'if [ -z "${{{DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}:-}}" ]; then',
            f"  echo {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV + ' is not set; skipping manifest export')}",
            "  exit 0",
            "fi",
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py export-manifests \\",
            '  --market-data-root "$MARKET_DATA_ROOT" \\',
            '  --catalog-root "$CATALOG_ROOT" \\',
            '  "${DAYS[@]}" \\',
            f"  --colo {shlex.quote(config.colo)} \\",
            f"  --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)}",
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/sync.py upload-manifests \\",
            '  --catalog-root "$CATALOG_ROOT" \\',
            '  --remote "$REMOTE" \\',
            f"  --colo {shlex.quote(config.colo)} \\",
            f"  --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "  --execute",
            "",
        ]
    )


def manifest_export_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=monte daily market data manifest export",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            "ExecStart=/opt/monte/bin/monte-manifest-export.sh",
            "TimeoutStartSec=6h",
            cpu_weight_line(BACKGROUND_CPU_WEIGHT),
            "",
        ]
    )


def manifest_export_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run monte daily manifest export",
            "",
            "[Timer]",
            f"OnCalendar={config.manifest_export_on_calendar}",
            "Persistent=true",
            "Unit=monte-manifest-export.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def catalog_upload_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run monte catalog upload periodically",
            "",
            "[Timer]",
            "OnBootSec=2min",
            f"OnUnitActiveSec={config.sync_interval}",
            "Unit=monte-catalog-upload.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def env_example(config: DeploymentConfig) -> str:
    # Every unit reads this one file, and systemd lets EnvironmentFile= override
    # Environment=, so a recorder's own settings stay in its unit.
    lines = [
        f"MARKET_DATA_ROOT={config.market_data_root}",
        f"AVRO_CODEC={config.avro_codec}",
        "MARKET_DATA_NATS_URL=nats://127.0.0.1:4222",
        f"MONTE_CATALOG_ROOT={config.catalog_root}",
        f"MONTE_RCLONE_REMOTE={config.rclone_remote or 'hetzner:your-bucket-name'}",
        f"MARKET_DATA_DIAGNOSTIC_SPOOL={config.diagnostic_spool_root}",
        "# Postgres/Neon URL used to publish market-data segment metadata.",
        f"# {DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}=postgresql://user:password@host/db?sslmode=require",
        "# Postgres/Neon URL used when market_stats_job.database_upload is true.",
        f"# {DEFAULT_MARKET_STATS_DATABASE_URL_ENV}=postgresql://user:password@host/db?sslmode=require",
        "# Optional: set to YYYY-MM-DD when rerunning the daily hourly stats job.",
        "# MONTE_STATS_DATE=2026-06-21",
        "# Optional: set to YYYY-MM-DD when exporting only one day's manifests.",
        "# MONTE_MANIFEST_DATE=2026-06-21",
        "# Databento live client key. Required only for Databento recorders.",
        "# DATABENTO_API_KEY=replace-me",
        "# Pyth Pro access token. Required only for Pyth recorders.",
        "# PYTH_PRO_API_KEY=replace-me",
    ]
    if not config.segment_compaction.enabled:
        lines.append(f"MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}")
    if config.rclone_config_path:
        lines.append(f"RCLONE_CONFIG={config.rclone_config_path}")
    return "\n".join(lines) + "\n"


def bundle_readme(config: DeploymentConfig) -> str:
    unit_names = "\n".join(f"- `{service.unit_name}`" for service in config.recorders)
    stats_timer = (
        "\nEnable `monte-hourly-market-stats.timer` to compute yesterday's "
        f"hourly statistics daily into `{config.market_stats_job.output_root}`.\n"
        if config.market_stats_job.enabled
        else ""
    )
    if config.viewer_service.enabled:
        if config.viewer_service.read_only:
            viewer_note = (
                f"\nEnable `{config.viewer_service.unit_name}` to serve the browser viewer "
                f"on `{config.viewer_service.bind}` in read-only mode "
                "(`LIVE_VIEWER_READ_ONLY=true`, `--read-only`): it refuses strategy "
                "control requests and can be restarted without affecting recording or "
                "trading.\n"
            )
        else:
            viewer_note = (
                f"\nEnable `{config.viewer_service.unit_name}` to serve the browser viewer "
                f"on `{config.viewer_service.bind}`. It is not read-only: anyone who can "
                "reach its port can change running strategies' modes and drawdown limits, "
                "so keep it on loopback or behind an authenticating proxy. It can be "
                "restarted without affecting recording or trading.\n"
            )
    else:
        viewer_note = ""
    return f"""# monte Deployment Bundle

Generated files for installing monte recorders on a host.

## Install Sketch

```sh
sudo mkdir -p /opt/monte/bin /etc/monte
sudo cp bin/monte-spool-ingest.sh bin/monte-catalog-upload.sh bin/monte-manifest-export.sh /opt/monte/bin/
sudo install -m 0600 -o root -g root etc/monte.env.example {config.env_file}
sudo cp systemd/*.service systemd/*.timer /etc/systemd/system/
sudo install -d {config.recorded_instruments_dir}
sudo cp etc/recorded-instruments/*.json {config.recorded_instruments_dir}/  # if any unit lists its instruments
sudo install -D -m 0644 etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME} /etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME}
sudo systemd-tmpfiles --create /etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME}
sudo systemctl daemon-reload
sudo systemctl enable --now monte-spool-ingest.timer
sudo systemctl enable --now monte-catalog-upload.timer
sudo systemctl enable --now monte-manifest-export.timer
```

Enable recorder units after reviewing `{config.env_file}` and building release binaries in
`{config.repo_path}/target/release`.
{stats_timer}{viewer_note}

## Recorder Units

{unit_names if unit_names else "- none configured"}
"""


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "generate":
        config = with_market_stats_job_mode(
            DeploymentConfig.from_file(args.config), args.market_stats_job
        )
        written = generate_deployment(config, args.output_dir)
        print(json.dumps({"written": [str(path) for path in written]}, indent=2))
        return 0
    if args.command == "validate":
        config = DeploymentConfig.from_file(args.config)
        errors = validate_deployment(config, repo_root=args.repo_root)
        try:
            colos_path = args.colos or control_repo.colos_file()
        except ValueError as error:
            errors.append(f"colos: {error}")
        else:
            errors.extend(colo_errors(config, colos_path))
        print(json.dumps({"ok": not errors, "errors": errors}, indent=2))
        return 0 if not errors else 1
    parser.error("a command is required")
    return 2


_RENAMED_RECORDER_BINARIES = {
    "kuru_historical_market_data_writer": "kuru_recorder",
}


SPOT_OR_PERP = ("spot", "perp")
# The (dataset, book_schema) subscriptions a Databento recorder may record:
# `DATASETS` in crates/venues/src/databento.rs, which a test keeps in step.
DATABENTO_SUBSCRIPTIONS: tuple[tuple[str, str], ...] = (
    ("EQUS.MINI", "mbp-1"),
    ("XNAS.BASIC", "cmbp-1"),
    ("XNAS.ITCH", "mbp-10"),
    ("XNAS.ITCH", "mbo"),
    ("ARCX.PILLAR", "mbp-10"),
    ("ARCX.PILLAR", "mbo"),
    ("BATS.PITCH", "mbp-10"),
    ("BATS.PITCH", "mbo"),
    ("XNYS.PILLAR", "mbp-10"),
    ("XNYS.PILLAR", "mbo"),
    ("IEXG.TOPS", "mbp-1"),
    ("EDGX.PITCH", "mbp-10"),
    ("EDGX.PITCH", "mbo"),
)
DATABENTO_DATASETS = tuple(dict.fromkeys(dataset for dataset, _ in DATABENTO_SUBSCRIPTIONS))


def _resolve_databento_schema(dataset: str, raw_schema: object) -> str:
    allowed = tuple(schema for ds, schema in DATABENTO_SUBSCRIPTIONS if ds == dataset)
    if raw_schema is None:
        return allowed[0]
    if not isinstance(raw_schema, str):
        raise ValueError(f"DATABENTO_SCHEMA must be a string, got {raw_schema!r}")
    normalized = raw_schema.strip().lower()
    aliases = {"mbp1": "mbp-1", "cmbp1": "cmbp-1", "mbp10": "mbp-10"}
    normalized = aliases.get(normalized, normalized)
    if normalized not in allowed:
        raise ValueError(
            f"DATABENTO_SCHEMA {raw_schema!r} is not supported for {dataset}; "
            f"expected {' or '.join(allowed)}"
        )
    return normalized


# Recorders that record their categories over separate connections, and the
# variable that picks the one category a process records, with its values:
# spot or perp, or a Databento dataset, each its own live session. Each
# category runs as its own unit: in one process, a connection that ended in
# one category left the other keeping the process alive, so systemd never
# restarted it and the first category went unrecorded for days.
CATEGORY_RECORDERS: dict[str, tuple[str, tuple[str, ...]]] = {
    "based_recorder": ("BASED_CATEGORY", SPOT_OR_PERP),
    "binance_recorder": ("BINANCE_CATEGORY", SPOT_OR_PERP),
    "bitget_recorder": ("BITGET_CATEGORY", SPOT_OR_PERP),
    "bybit_recorder": ("BYBIT_CATEGORY", SPOT_OR_PERP),
    "gate_recorder": ("GATE_CATEGORY", SPOT_OR_PERP),
    "kalshi_recorder": ("KALSHI_CATEGORY", ("event", "perp")),
    "kucoin_recorder": ("KUCOIN_CATEGORY", SPOT_OR_PERP),
    "okx_recorder": ("OKX_CATEGORY", SPOT_OR_PERP),
    "databento_recorder": ("DATABENTO_DATASET", DATABENTO_DATASETS),
}


def _recorder_service_from_dict(data: JsonObject) -> RecorderService:
    if not isinstance(data, dict):
        raise ValueError("recorders entries must be JSON objects")
    name = data.get("name")
    binary = data.get("binary")
    if not isinstance(name, str) or not name:
        raise ValueError("recorder name is required")
    if not isinstance(binary, str) or not binary:
        raise ValueError("recorder binary is required")
    renamed = _RENAMED_RECORDER_BINARIES.get(binary)
    if renamed is None and binary.endswith("_market_data_writer"):
        renamed = binary.removesuffix("_market_data_writer") + "_recorder"
    if renamed is not None:
        # A stale build of the old name can still sit in target/release, so
        # running it would not fail; it would run old code.
        raise ValueError(f"recorder {name}: binary {binary} was renamed to {renamed}")
    extra_env = data.get("extra_env")
    if extra_env is not None and not isinstance(extra_env, dict):
        raise ValueError("recorder extra_env must be an object")
    category = CATEGORY_RECORDERS.get(binary)
    if category is not None:
        category_env, values = category
        dataset_or_cat = (extra_env or {}).get(category_env)
        if dataset_or_cat not in values:
            raise ValueError(
                f"recorder {name}: {binary} records one category per unit; "
                f"set extra_env.{category_env} to {' or '.join(values)}"
            )
        if binary == "databento_recorder":
            try:
                _resolve_databento_schema(dataset_or_cat, (extra_env or {}).get("DATABENTO_SCHEMA"))
            except ValueError as exc:
                raise ValueError(f"recorder {name}: {exc}") from exc
    stale = [key for key in ("config_env", "config_path") if key in data]
    if stale:
        raise ValueError(
            f"recorder {name}: remove {' and '.join(stale)}; no recorder reads a market "
            "config, each lists its markets under instruments"
        )
    if RECORDED_INSTRUMENTS_ENV in (extra_env or {}):
        raise ValueError(
            f"recorder {name}: set the recorded instruments with instruments, "
            f"not extra_env.{RECORDED_INSTRUMENTS_ENV}"
        )
    return RecorderService(
        name=name,
        binary=binary,
        extra_env={str(key): str(value) for key, value in (extra_env or {}).items()},
        instruments=parse_instruments(name, binary, data.get("instruments")),
        busy_poll_cpu=cpu_isolation.parse_busy_poll_cpu(name, data.get("busy_poll_cpu")),
        direct_socket=direct_socket.parse(name, data.get("direct_socket")),
        direct_ring_mib=direct_socket.parse_ring_mib(name, data.get("direct_ring_mib")),
        direct_ring_mib_overrides=direct_socket.parse_ring_mib_overrides(
            name, data.get("direct_ring_mib_overrides")
        ),
    )


def _viewer_service_from_dict(data: Any) -> ViewerService:
    if data is None:
        return ViewerService()
    if not isinstance(data, dict):
        raise ValueError("viewer_service must be a JSON object")
    book_depth = data.get("book_depth")
    read_only = data.get("read_only", False)
    if not isinstance(read_only, bool):
        raise ValueError("viewer_service.read_only must be a boolean")
    return ViewerService(
        enabled=bool(data.get("enabled", False)),
        bind=str(data.get("bind", DEFAULT_VIEWER_BIND)),
        nats_url=str(data.get("nats_url", DEFAULT_VIEWER_NATS_URL)),
        subjects=_string_tuple(
            data.get("subjects"), "viewer_service.subjects", DEFAULT_VIEWER_SUBJECTS
        ),
        strategy_subjects=_string_tuple(
            data.get("strategy_subjects"), "viewer_service.strategy_subjects", ()
        ),
        book_depth=None if book_depth is None else int(book_depth),
        allowed_origins=_string_tuple(
            data.get("allowed_origins"), "viewer_service.allowed_origins", ()
        ),
        read_only=read_only,
    )


def _string_tuple(value: Any, field: str, default: tuple[str, ...]) -> tuple[str, ...]:
    if value is None:
        return default
    if not isinstance(value, list):
        raise ValueError(f"{field} must be an array")
    return tuple(str(item) for item in value)


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deployment-services",
        description="Generate and validate systemd service scaffolding for monte deployments.",
    )
    subparsers = parser.add_subparsers(dest="command")

    generate = subparsers.add_parser(
        "generate",
        help="generate a deployment service bundle",
    )
    generate.add_argument("--config", required=True, help="deployment config JSON")
    generate.add_argument("--output-dir", required=True, help="directory to write bundle")
    generate.add_argument(
        "--market-stats-job",
        choices=MARKET_STATS_JOB_MODES,
        default="config",
        help=(
            "write the hourly market stats job as configured, fetching its day "
            "from object storage (for a host that records nothing), or not at all"
        ),
    )

    validate = subparsers.add_parser(
        "validate",
        help="validate a deployment service config against a repo checkout",
    )
    validate.add_argument("--config", required=True, help="deployment config JSON")
    validate.add_argument("--repo-root", default=".", help="local repo root")
    validate.add_argument(
        "--colos",
        help="the installation's colos file (default: deploy/colos.csv in $MONTE_CONTROL_REPO)",
    )
    return parser


if __name__ == "__main__":
    raise SystemExit(main())
