"""The daily hourly market stats job: its config, script, unit, and timer."""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
import shlex
from typing import TYPE_CHECKING, Any

from .cpu_weights import BACKGROUND_CPU_WEIGHT, cpu_weight_line
from monte._config import optional_str as _optional_str
from monte.market_data.colo import require_colo

if TYPE_CHECKING:
    from .services import DeploymentConfig

DEFAULT_MARKET_STATS_OUTPUT_ROOT = "/data/hourly-market-stats"
DEFAULT_MARKET_STATS_ON_CALENDAR = "*-*-* 01:15:00 UTC"
DEFAULT_MARKET_STATS_DATABASE_URL_ENV = "MARKET_STATS_DATABASE_URL"
DEFAULT_MARKET_STATS_TABLE = "hourly_market_stats"
DEFAULT_MARKET_STATS_CATALOG_ROOT = "/data/monte-stats-catalog"
DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV = "MARKET_DATA_SEGMENTS_DATABASE_URL"
DEFAULT_MARKET_DATA_SEGMENTS_TABLE = "market_data_segments"
# How long a fetching job waits for the day's uploads before failing.
UPLOAD_WAIT_ATTEMPTS = 24
UPLOAD_WAIT_SECONDS = 300
MARKET_STATS_ENV_EXAMPLE = "monte-market-stats.env.example"
MARKET_STATS_TIMER = "monte-hourly-market-stats.timer"
MARKET_STATS_SERVICE = "monte-hourly-market-stats.service"
MARKET_STATS_SCRIPT = "/opt/monte/bin/monte-hourly-market-stats.sh"
# How `services.py generate` writes the job: as the services config says,
# fetching from object storage whatever it says, or not at all. The host
# deploy helper picks one per host.
MARKET_STATS_JOB_MODES = ("config", "fetch", "off")


@dataclass(frozen=True)
class MarketStatsJob:
    enabled: bool = False
    output_root: str = DEFAULT_MARKET_STATS_OUTPUT_ROOT
    on_calendar: str = DEFAULT_MARKET_STATS_ON_CALENDAR
    instruments: tuple[str, ...] = ()
    sample_interval_ms: int = 60_000
    # Fetch the day from object storage into a scratch directory the run
    # deletes, rather than replay this host's own recordings: for a host that
    # records nothing, such as a research host.
    fetch: bool = False
    refresh_manifest: bool = False
    output_format: str = "csv"
    signal_sampling_binary: str = "target/release/signal_sampling"
    database_upload: bool = False
    database_url_env: str = DEFAULT_MARKET_STATS_DATABASE_URL_ENV
    database_table: str = DEFAULT_MARKET_STATS_TABLE
    psql_bin: str = "psql"
    # Manifests for instrument discovery, including segments not yet uploaded.
    catalog_root: str = DEFAULT_MARKET_STATS_CATALOG_ROOT
    # Whose recordings the stats describe; by default the host's own colo.
    # The stats table has no colo column, so only one colo's job may load it.
    colo: str | None = None


def market_stats_colo(config: DeploymentConfig) -> str:
    """The colo the stats job reads: its own setting, else the host's."""
    return config.market_stats_job.colo or config.colo


def market_stats_job_errors(config: DeploymentConfig) -> list[str]:
    errors: list[str] = []
    if not config.market_stats_job.enabled:
        return errors
    job = config.market_stats_job
    if job.output_format not in {"csv", "json"}:
        errors.append("market_stats_job.output_format must be csv or json")
    if job.database_upload and job.output_format != "csv":
        errors.append("market_stats_job.database_upload requires output_format csv")
    if job.database_upload and not _valid_table_name(job.database_table):
        errors.append("market_stats_job.database_table must be TABLE or SCHEMA.TABLE")
    if job.database_upload and not job.database_url_env:
        errors.append("market_stats_job.database_url_env is required")
    if job.sample_interval_ms <= 0:
        errors.append("market_stats_job.sample_interval_ms must be positive")
    if job.fetch and not config.rclone_remote:
        errors.append("market_stats_job.fetch requires rclone_remote")
    if job.colo is not None:
        try:
            require_colo(job.colo)
        except ValueError as error:
            errors.append(f"market_stats_job.colo: {error}")
        # Without fetch the job replays this host's own recordings, which
        # are only ever its own colo's.
        if not job.fetch and job.colo != config.colo:
            errors.append(
                f"market_stats_job.colo {job.colo} differs from the host's colo "
                f"{config.colo}: a job that replays local files needs fetch to read another colo"
            )
    return errors


def with_market_stats_job_mode(config: DeploymentConfig, mode: str) -> DeploymentConfig:
    """`config` with its stats job as `mode` (see `MARKET_STATS_JOB_MODES`)."""
    if mode not in MARKET_STATS_JOB_MODES:
        raise ValueError(f"market stats job mode must be one of {MARKET_STATS_JOB_MODES}")
    if mode == "config":
        return config
    job = config.market_stats_job
    if mode == "off":
        return replace(config, market_stats_job=replace(job, enabled=False))
    if not job.enabled:
        raise ValueError("market_stats_job.enabled is false; nothing to fetch for")
    return replace(config, market_stats_job=replace(job, fetch=True))


def write_market_stats_job(
    config: DeploymentConfig, *, bin_dir: Path, systemd_dir: Path, env_dir: Path
) -> list[Path]:
    """Write the job's script, unit, and timer, when it is enabled, and for a
    fetching job the env file a host without recorders starts from."""
    written: list[Path] = []
    if not config.market_stats_job.enabled:
        return written
    if config.market_stats_job.fetch:
        env_path = env_dir / MARKET_STATS_ENV_EXAMPLE
        env_path.write_text(market_stats_env_example(config), encoding="utf-8")
        written.append(env_path)
    stats_script = bin_dir / "monte-hourly-market-stats.sh"
    stats_script.write_text(hourly_market_stats_script(config), encoding="utf-8")
    stats_script.chmod(0o755)
    written.append(stats_script)

    stats_service = systemd_dir / "monte-hourly-market-stats.service"
    stats_service.write_text(hourly_market_stats_unit(config), encoding="utf-8")
    written.append(stats_service)

    stats_timer = systemd_dir / "monte-hourly-market-stats.timer"
    stats_timer.write_text(hourly_market_stats_timer(config), encoding="utf-8")
    written.append(stats_timer)
    return written


def hourly_market_stats_script(config: DeploymentConfig) -> str:
    job = config.market_stats_job
    remote_setup: list[str] = []
    fetch_args: list[str] = []
    if job.fetch:
        if config.rclone_remote:
            remote_setup.append(f"REMOTE={shlex.quote(config.rclone_remote)}")
        else:
            remote_setup.append(
                "REMOTE=${MONTE_RCLONE_REMOTE:?set MONTE_RCLONE_REMOTE}"
            )
        fetch_args.extend(['  --remote "$REMOTE" \\', "  --fetch \\"])
        if job.refresh_manifest:
            fetch_args.append("  --refresh-manifest \\")

    instrument_args = [
        f"  --instrument {shlex.quote(instrument)} \\"
        for instrument in job.instruments
    ]
    optional_args = [
        *fetch_args,
        *instrument_args,
    ]

    # Discovery reads manifests. The shared catalog lists only uploaded
    # segments, so an upload backlog hides instruments whose files are already
    # on this host. Without fetch the job replays local files, so discover from
    # a stats-only catalog that also lists the local segments.
    discovery_lines: list[str] = []
    discovery_root = '"$CATALOG_ROOT"'
    if job.fetch:
        discovery_lines = _fetch_discovery_lines(config)
    elif not job.instruments:
        segments_env = DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV
        discovery_root = '"$DISCOVERY_ROOT"'
        discovery_lines = [
            'DISCOVERY_ROOT="$CATALOG_ROOT"',
            f'if [ -n "${{{segments_env}:-}}" ]; then',
            f"  {shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py export-manifests \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$STATS_CATALOG_ROOT" \\',
            '    --date "$DATE" \\',
            f"    --colo {shlex.quote(market_stats_colo(config))} \\",
            f"    --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)} \\",
            "    --status closed_local \\",
            "    --status upload_pending \\",
            "    --status uploading",
            '  DISCOVERY_ROOT="$STATS_CATALOG_ROOT"',
            "fi",
            "",
        ]

    command_lines = [
        # One instrument's failed replay must not cost every other
        # instrument its day; the rows that computed are still loaded below.
        "set +e",
        f"{shlex.quote(config.python_bin)} scripts/market_data/hourly_market_stats.py \\",
        '  --date "$DATE" \\',
        f"  --colo {shlex.quote(market_stats_colo(config))} \\",
        '  --market-data-root "$MARKET_DATA_ROOT" \\',
        f"  --catalog-root {discovery_root} \\",
        f"  --signal-sampling-binary {shlex.quote(job.signal_sampling_binary)} \\",
        f"  --format {shlex.quote(job.output_format)} \\",
        f"  --sample-interval-ms {job.sample_interval_ms} \\",
        "  --keep-going \\",
        *optional_args,
        '  --output "$OUTPUT_PATH"',
        "STATS_STATUS=$?",
        "set -e",
        'if [ ! -s "$OUTPUT_PATH" ]; then',
        '  exit "$STATS_STATUS"',
        "fi",
    ]
    database_lines: list[str] = []
    if job.database_upload:
        database_lines = [
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/hourly_market_stats_db.py upsert \\",
            '  --csv "$OUTPUT_PATH" \\',
            f"  --database-url-env {shlex.quote(job.database_url_env)} \\",
            f"  --table-name {shlex.quote(job.database_table)} \\",
            f"  --psql-bin {shlex.quote(job.psql_bin)}",
        ]
    roots = (
        _fetch_root_lines(config)
        if job.fetch
        else [
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            f"STATS_CATALOG_ROOT={shlex.quote(job.catalog_root)}",
        ]
    )
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"OUTPUT_ROOT={shlex.quote(job.output_root)}",
            *remote_setup,
            'DATE="${MONTE_STATS_DATE:-$(date -u -d yesterday +%F)}"',
            'mkdir -p "$OUTPUT_ROOT"',
            *roots,
            'OUTPUT_PATH="$OUTPUT_ROOT/hourly-market-stats-$DATE.'
            + job.output_format
            + '"',
            # A stale file from an earlier run must not be uploaded as today's.
            'rm -f "$OUTPUT_PATH"',
            "",
            *discovery_lines,
            *command_lines,
            *database_lines,
            "",
            'exit "$STATS_STATUS"',
            "",
        ]
    )


def _fetch_root_lines(config: DeploymentConfig) -> list[str]:
    """Check the environment, then make the run's scratch roots.

    A day is about 10 GB across all instruments, so the run fetches into a
    directory it deletes on exit, however it exits, rather than into the
    host's market-data root, where days would pile up.
    """
    job = config.market_stats_job
    segments_env = DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV
    required = [segments_env]
    if job.database_upload:
        required.append(job.database_url_env)
    return [
        # Fail before fetching anything when the env file lacks a URL.
        *(f': "${{{env}:?set {env}}}"' for env in required),
        'SCRATCH_ROOT="$(mktemp -d "$OUTPUT_ROOT/.fetch-$DATE.XXXXXX")"',
        "trap 'rm -rf \"$SCRATCH_ROOT\"' EXIT",
        'MARKET_DATA_ROOT="$SCRATCH_ROOT/market_data"',
        'CATALOG_ROOT="$SCRATCH_ROOT/catalog"',
    ]


def _fetch_discovery_lines(config: DeploymentConfig) -> list[str]:
    """Wait for the day's uploads, then list them from the segment index.

    Only uploaded segments can be fetched, so a backlog on the recording host
    would silently drop instruments, or hours of them: the job waits until the
    index shows none of the day's segments left to upload, and fails if that
    takes too long. The day's manifests then come straight from the index,
    not from the bucket's nightly export, which may predate the last upload.
    """
    job = config.market_stats_job
    python = shlex.quote(config.python_bin)
    table = shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)
    psql = shlex.quote(job.psql_bin)
    return [
        f"{python} scripts/market_data/await_uploads.py \\",
        f"  --colo {shlex.quote(market_stats_colo(config))} \\",
        '  --date "$DATE" \\',
        f"  --table-name {table} \\",
        f"  --psql-bin {psql} \\",
        f"  --attempts {UPLOAD_WAIT_ATTEMPTS} \\",
        f'  --interval-seconds "${{MONTE_STATS_UPLOAD_WAIT_SECONDS:-{UPLOAD_WAIT_SECONDS}}}"',
        f"{python} scripts/market_data/metadata_db.py export-manifests \\",
        '  --market-data-root "$MARKET_DATA_ROOT" \\',
        '  --catalog-root "$CATALOG_ROOT" \\',
        '  --date "$DATE" \\',
        f"  --colo {shlex.quote(market_stats_colo(config))} \\",
        f"  --table-name {table} \\",
        f"  --psql-bin {psql}",
        "",
    ]


def market_stats_env_example(config: DeploymentConfig) -> str:
    """The env file for a host that runs only this job: rclone, and the two
    database URLs, left for the operator to fill in."""
    job = config.market_stats_job
    lines = ["# Environment for the hourly market stats job alone."]
    if config.rclone_config_path:
        lines.append(f"RCLONE_CONFIG={config.rclone_config_path}")
    lines += [
        "# The segment index, to wait for the day's uploads and list them.",
        f"{DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}=",
    ]
    if job.database_upload:
        lines += [
            "# Where the day's rows are loaded.",
            f"{job.database_url_env}=",
        ]
    return "\n".join(lines) + "\n"


def hourly_market_stats_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=monte daily hourly market statistics",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            "ExecStart=/opt/monte/bin/monte-hourly-market-stats.sh",
            "TimeoutStartSec=6h",
            cpu_weight_line(BACKGROUND_CPU_WEIGHT),
            "",
        ]
    )


def hourly_market_stats_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run monte daily hourly market statistics",
            "",
            "[Timer]",
            f"OnCalendar={config.market_stats_job.on_calendar}",
            "Persistent=true",
            "Unit=monte-hourly-market-stats.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def market_stats_job_from_dict(data: Any) -> MarketStatsJob:
    if data is None:
        return MarketStatsJob()
    if not isinstance(data, dict):
        raise ValueError("market_stats_job must be a JSON object")
    instruments = data.get("instruments", [])
    if not isinstance(instruments, list):
        raise ValueError("market_stats_job.instruments must be an array")
    return MarketStatsJob(
        enabled=bool(data.get("enabled", False)),
        output_root=str(data.get("output_root", DEFAULT_MARKET_STATS_OUTPUT_ROOT)),
        on_calendar=str(data.get("on_calendar", DEFAULT_MARKET_STATS_ON_CALENDAR)),
        instruments=tuple(str(instrument) for instrument in instruments),
        sample_interval_ms=int(data.get("sample_interval_ms", 60_000)),
        fetch=bool(data.get("fetch", False)),
        refresh_manifest=bool(data.get("refresh_manifest", False)),
        output_format=str(data.get("output_format", "csv")),
        signal_sampling_binary=str(
            data.get("signal_sampling_binary", "target/release/signal_sampling")
        ),
        database_upload=bool(data.get("database_upload", False)),
        database_url_env=str(
            data.get("database_url_env", DEFAULT_MARKET_STATS_DATABASE_URL_ENV)
        ),
        database_table=str(data.get("database_table", DEFAULT_MARKET_STATS_TABLE)),
        psql_bin=str(data.get("psql_bin", "psql")),
        catalog_root=str(data.get("catalog_root", DEFAULT_MARKET_STATS_CATALOG_ROOT)),
        colo=_optional_str(data.get("colo")),
    )


def _valid_table_name(table_name: str) -> bool:
    parts = table_name.split(".")
    return len(parts) in {1, 2} and all(_valid_identifier(part) for part in parts)


def _valid_identifier(value: str) -> bool:
    if not value:
        return False
    if not (value[0].isalpha() or value[0] == "_"):
        return False
    return all(character.isalnum() or character == "_" for character in value)


def install_market_stats_job_commands(
    *, become: str, bundle_dir: str, env_file: str
) -> list[str]:
    """Install only the stats job, fetching each day from object storage, on a
    host that installs no other service, from a bundle generated with
    `--market-stats-job fetch` and staged at `bundle_dir`. Arguments are
    shell-quoted already.

    The env file is installed from its example only if missing; the operator
    fills in the database URLs.
    """
    return [
        f"{become}install -d -m 0755 /opt/monte/bin /etc/monte /etc/systemd/system",
        f"{become}install -m 0755 {bundle_dir}/bin/monte-hourly-market-stats.sh {MARKET_STATS_SCRIPT}",
        (
            f"{become}test -f {env_file} || "
            f"{become}install -m 0600 -o root -g root "
            f"{bundle_dir}/etc/{MARKET_STATS_ENV_EXAMPLE} {env_file}"
        ),
        f"{become}chown root:root {env_file} && {become}chmod 0600 {env_file}",
        f"{become}install -m 0644 {bundle_dir}/systemd/{MARKET_STATS_SERVICE} /etc/systemd/system/",
        f"{become}install -m 0644 {bundle_dir}/systemd/{MARKET_STATS_TIMER} /etc/systemd/system/",
        f"{become}systemctl daemon-reload",
        f"{become}systemctl enable --now {MARKET_STATS_TIMER}",
    ]


def retire_market_stats_job_command(become: str) -> str:
    """Stop and remove the stats job where an earlier deploy installed it, as
    on a recording host once another host runs the job."""
    timer = f"/etc/systemd/system/{MARKET_STATS_TIMER}"
    service = f"/etc/systemd/system/{MARKET_STATS_SERVICE}"
    return (
        f"if [ -e {timer} ]; then "
        f"{become}systemctl disable --now {MARKET_STATS_TIMER} && "
        f"{become}rm -f {timer} {service} {MARKET_STATS_SCRIPT} && "
        f"{become}systemctl daemon-reload; fi"
    )
