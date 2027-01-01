"""Where a host deploy stages the files root installs.

The service user owns the checkout and parses untrusted network data, so root
must never run code from the checkout or install from a path that user can
write. A deploy instead:

- generates the services bundle on the machine running the plan, from that
  machine's checkout and the same services config it uploads;
- uploads the bundle and the configs into a staging directory on the host
  that it creates fresh, owner-only (0700), under a random name, so no other
  account can read the credentials or swap a file before root installs it;
- installs from that directory by exact file names, checked here, never by
  glob; and
- removes each config once installed, and the directory at the end.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path, PurePosixPath
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
from tempfile import TemporaryDirectory

from monte._recorder import RECORDER_PROGRAM
from monte._subprocess import with_cleanup as with_cleanup
from . import (
    cpu_isolation,
    direct_socket,
    direct_waker,
    recorded_instruments,
    segment_compaction,
)
from .cpu_weights import DROPIN_FILE_NAME, DROPINS
from .market_stats_job import (
    MARKET_STATS_TIMER,
    retire_market_stats_job_command,
    with_market_stats_job_mode,
)
from .services import DeploymentConfig, WALLET_LOCK_TMPFILES_NAME, generate_deployment

REMOTE_STAGING_PARENT = "/tmp"
STAGING_PREFIX = "monte-deploy-"
# A different name locally, so the two never collide when the host deployed
# to is the machine running the plan.
LOCAL_STAGING_PREFIX = "monte-bundle-"
SERVICES_CONFIG_NAME = "production-services.json"
RCLONE_CONFIG_NAME = "rclone.conf"
BUNDLE_NAME = "bundle"
SERVICES_SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "deployment" / "services.py"

_TOKEN = re.compile(r"[A-Za-z0-9_-]+")
_UNIT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9@._-]*\.(service|timer)")
_INSTRUMENTS_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\.json")


@dataclass(frozen=True)
class Staging:
    """A deploy's staging directories: one on the machine running the plan,
    for the generated bundle, and one on the host."""

    local_dir: str
    remote_dir: str

    @classmethod
    def create(cls, token: str | None = None) -> "Staging":
        """Name both directories after `token`, random unless given (tests).

        Each is created with `mkdir -m 0700`, which fails if the name exists,
        so the random name works as `mktemp -d` does while staying known to
        the later upload actions of a plan built before any of them runs.
        Nothing is created while the plan is only built or printed.
        """
        token = secrets.token_hex(16) if token is None else token
        if not _TOKEN.fullmatch(token):
            raise ValueError(f"staging token must match {_TOKEN.pattern}: {token!r}")
        return cls(
            local_dir=str(Path(tempfile.gettempdir()) / (LOCAL_STAGING_PREFIX + token)),
            remote_dir=f"{REMOTE_STAGING_PARENT}/{STAGING_PREFIX + token}",
        )

    @property
    def local_bundle(self) -> str:
        return str(Path(self.local_dir) / BUNDLE_NAME)

    def remote(self, name: str) -> str:
        return f"{self.remote_dir}/{name}"

    @property
    def remote_bundle(self) -> str:
        return self.remote(BUNDLE_NAME)


def create_local_dir_argv(staging: Staging) -> list[str]:
    return ["mkdir", "-m", "0700", staging.local_dir]


def generate_bundle_argv(
    staging: Staging, services_config_path: str, market_stats_job_mode: str
) -> list[str]:
    """Run this checkout's generator, as the operator, on the same config the
    plan uploads."""
    return [
        sys.executable,
        str(SERVICES_SCRIPT),
        "generate",
        "--config",
        services_config_path,
        "--output-dir",
        staging.local_bundle,
        "--market-stats-job",
        market_stats_job_mode,
    ]


def remove_local_dir_argv(staging: Staging) -> list[str]:
    return ["rm", "-rf", staging.local_dir]


def create_remote_dir_command(staging: Staging) -> str:
    """Run as the SSH user, which then owns the directory and uploads into it."""
    return f"mkdir -m 0700 {shlex.quote(staging.remote_dir)}"


def remove_remote_dir_command(staging: Staging, become: str) -> str:
    """Root may have taken the directory by then, so remove it as root."""
    return f"{become}rm -rf {shlex.quote(staging.remote_dir)}"


def local_commit() -> str:
    """The commit of the checkout whose generator writes the bundle."""
    return subprocess.run(
        ["git", "-C", str(SERVICES_SCRIPT.parents[2]), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def check_commit_command(repo_path: str, commit: str) -> str:
    """Fail unless the host checkout is at `commit`, the commit the bundle is
    generated from, so its units match the binaries the host builds. Run as
    the service user, which owns the checkout."""
    repo = shlex.quote(repo_path)
    expected = shlex.quote(commit)
    return (
        f'head=$(git -C {repo} rev-parse HEAD) && if [ "$head" != {expected} ]; then '
        f'echo "deploy: host checkout is at $head, but the bundle is generated from "{expected}'
        '"; deploy from a checkout at the host\'s commit, or pass --allow-commit-mismatch" >&2; '
        "exit 1; fi"
    )



@dataclass(frozen=True)
class BundleFiles:
    """The names in a generated bundle that root installs by name."""

    units: tuple[str, ...]
    recorded_instruments: tuple[str, ...]


def bundle_files(config: DeploymentConfig, market_stats_job_mode: str) -> BundleFiles:
    """Generate the bundle `config` makes into a scratch directory and list
    the unit and recorded instruments files in it.

    The plan's generate action, run later from the same config, writes the
    same names. Each is checked, so a name from the config cannot reach the
    install command as a path or a shell word.
    """
    config = with_market_stats_job_mode(config, market_stats_job_mode)
    # Checked before generating, which writes them as paths; a recorder's
    # unit name also reaches `systemctl`.
    for service in config.recorders:
        _check_name(service.unit_name, _UNIT_NAME, "systemd unit")
        _check_name(
            recorded_instruments.file_name(service.name),
            _INSTRUMENTS_NAME,
            "recorded instruments file",
        )
    with TemporaryDirectory() as tmp:
        written = [
            PurePosixPath(path.relative_to(tmp).as_posix())
            for path in generate_deployment(config, tmp)
        ]
    units = sorted(path.name for path in written if path.parent == PurePosixPath("systemd"))
    instruments = sorted(
        path.name
        for path in written
        if path.parent == PurePosixPath(recorded_instruments.BUNDLE_DIR)
    )
    for unit in units:
        _check_name(unit, _UNIT_NAME, "systemd unit")
    # A busy-polling strategy's unit name reaches the install as a path.
    for unit, _ in config.cpu_isolation.strategies:
        _check_name(unit, cpu_isolation.STRATEGY_UNIT, "strategy unit")
    for name in instruments:
        _check_name(name, _INSTRUMENTS_NAME, "recorded instruments file")
    return BundleFiles(units=tuple(units), recorded_instruments=tuple(instruments))


def _check_name(name: str, pattern: re.Pattern[str], kind: str) -> None:
    if not pattern.fullmatch(name):
        raise ValueError(f"refusing to install {name!r}: not a valid {kind} name")


def _env_line(key: str) -> str:
    """A `grep` and `sed` pattern for the start of a line that sets `key` in an
    env file, up to its value. systemd ignores blanks around the name.

    Repeats with `\\{0,\\}`, since root's commands must hold no `*`."""
    blanks = r"[[:space:]]\{0,\}"
    return f"^{blanks}{key}{blanks}={blanks}"


def env_file_roots_check(services_config: DeploymentConfig, become: str) -> str:
    """Fail unless the installed env file's roots, if it sets them, are this
    config's colo trees, and it sets nothing `segment_compaction` does, nor a
    direct socket, which every recorder on the host would then try to serve,
    nor its ring size or waker, which would override each recorder's own.

    Units load the env file with `EnvironmentFile=`, whose settings override
    the units' own `Environment=`, and the env file is installed only once. A
    root left from before colos would keep every recorder writing outside its
    colo tree, where nothing registers or uploads it. A spool the config has
    since moved would keep them announcing where ingestion no longer reads. A
    segment spool left from before compaction would keep every segment from
    reaching the compactor.

    A first install has no env file yet, which passes.
    """
    env_file = shlex.quote(services_config.env_file)
    checks = []
    roots = [
        ("MARKET_DATA_ROOT", services_config.market_data_root),
        ("MONTE_CATALOG_ROOT", services_config.catalog_root),
        ("MARKET_DATA_DIAGNOSTIC_SPOOL", services_config.diagnostic_spool_root),
    ]
    if not services_config.segment_compaction.enabled:
        roots.append(("MARKET_DATA_SEGMENT_SPOOL", services_config.segment_spool_root))
    for key, root in roots:
        expected = shlex.quote(f"{key}={root}")
        message = shlex.quote(
            f"{services_config.env_file} sets {key} to another root than {root}: "
            "set it to that, since it overrides the units' own"
        )
        # systemd uses the last line that sets a key.
        checks.append(
            f"if {become}grep -qs '{_env_line(key)}' {env_file} && "
            f"[ \"$({become}grep '{_env_line(key)}' {env_file} | tail -n 1 | "
            f"sed 's/{_env_line(key)}/{key}=/')\" != {expected} ]; "
            f"then echo {message} >&2; exit 1; fi"
        )
    if services_config.segment_compaction.enabled:
        for key in segment_compaction.OWNED_RECORDER_ENV:
            message = shlex.quote(
                f"{services_config.env_file} sets {key}, which overrides what "
                "segment_compaction sets on every recorder: remove it"
            )
            checks.append(
                f"if {become}grep -qs '{_env_line(key)}' {env_file}; "
                f"then echo {message} >&2; exit 1; fi"
            )
    message = shlex.quote(
        f"{services_config.env_file} sets {direct_socket.DIRECT_SOCKET_ENV}, which would "
        "give every recorder the same socket: remove it, and set direct_socket on "
        "the recorders that need one"
    )
    checks.append(
        f"if {become}grep -qs '{_env_line(direct_socket.DIRECT_SOCKET_ENV)}' {env_file}; "
        f"then echo {message} >&2; exit 1; fi"
    )
    for key, setting in (
        (direct_socket.DIRECT_RING_MIB_ENV, "direct_ring_mib"),
        (direct_socket.DIRECT_RING_MIB_OVERRIDES_ENV, "direct_ring_mib_overrides"),
        (direct_waker.DIRECT_WAKER_ENV, "waker, which direct_waker sets"),
    ):
        message = shlex.quote(
            f"{services_config.env_file} sets {key}, which would override every "
            f"recorder's {setting}: remove it"
        )
        checks.append(
            f"if {become}grep -qs '{_env_line(key)}' {env_file}; "
            f"then echo {message} >&2; exit 1; fi"
        )
    # The install joins its commands as `(cmd) && (cmd)`. A check that opened
    # with its own parenthesis would start `((`, which bash reads as arithmetic.
    return "; ".join(checks)


def recorder_program_check(services_config: DeploymentConfig, become: str) -> str:
    """Fail the install unless the program the recorder units start is built:
    restarting them without it would stop every recorder on the host."""
    program = f"{services_config.repo_path}/target/release/{RECORDER_PROGRAM}"
    message = shlex.quote(
        f"{program} is missing or not executable; build on this host or run "
        "ship-release.py, then deploy again"
    )
    return f"{become}test -x {shlex.quote(program)} || {{ echo {message} >&2; exit 1; }}"


def install_services_commands(
    *,
    services_config: DeploymentConfig,
    become: str,
    enable_recorders: bool,
    runs_market_stats_job: bool,
    bundle_dir: str,
    bundle: BundleFiles,
) -> list[str]:
    """Root's commands that install the staged bundle at `bundle_dir`
    (shell-quoted already), each file by its exact name."""
    service_units = " ".join(
        shlex.quote(service.unit_name)
        for service in services_config.recorders
    )
    enable_recording = (
        f"{become}systemctl enable {service_units} && {become}systemctl restart {service_units}"
        if enable_recorders and service_units
        else "true"
    )
    instruments_dir = shlex.quote(services_config.recorded_instruments_dir)
    runs_stats = runs_market_stats_job and services_config.market_stats_job.enabled
    units = " ".join(f"{bundle_dir}/systemd/{shlex.quote(unit)}" for unit in bundle.units)
    instruments = " ".join(
        f"{bundle_dir}/etc/recorded-instruments/{shlex.quote(name)}"
        for name in bundle.recorded_instruments
    )
    cpu_check = cpu_isolation.host_check_command(services_config)
    return [
        *([cpu_check] if cpu_check else []),
        *(
            [recorder_program_check(services_config, become)]
            if enable_recorders and service_units
            else []
        ),
        # Before anything is installed: a running ingest timer would pick up a
        # new spool from the ingest script even if the install then refused.
        env_file_roots_check(services_config, become),
        f"{become}install -d -m 0755 /opt/monte/bin /etc/monte /etc/systemd/system",
        f"{become}install -m 0755 {bundle_dir}/bin/monte-spool-ingest.sh /opt/monte/bin/monte-spool-ingest.sh",
        f"{become}install -m 0755 {bundle_dir}/bin/monte-catalog-upload.sh /opt/monte/bin/monte-catalog-upload.sh",
        f"{become}install -m 0755 {bundle_dir}/bin/monte-manifest-export.sh /opt/monte/bin/monte-manifest-export.sh",
        *(
            [
                f"{become}install -m 0755 {bundle_dir}/bin/monte-hourly-market-stats.sh /opt/monte/bin/monte-hourly-market-stats.sh"
            ]
            if runs_stats
            else []
        ),
        (
            f"{become}test -f {shlex.quote(services_config.env_file)} || "
            f"{become}install -m 0600 -o root -g root "
            f"{bundle_dir}/etc/monte.env.example {shlex.quote(services_config.env_file)}"
        ),
        (
            f"{become}chown root:root {shlex.quote(services_config.env_file)} && "
            f"{become}chmod 0600 {shlex.quote(services_config.env_file)}"
        ),
        *(
            [
                f"{become}install -d -m 0755 {instruments_dir}",
                f"{become}install -m 0644 {instruments} {instruments_dir}/",
            ]
            if bundle.recorded_instruments
            else []
        ),
        f"{become}install -m 0644 {units} /etc/systemd/system/",
        # CPU weights for strategies, NATS, and SSH sessions, units this
        # bundle does not write. A reload applies them to running units.
        *(
            f"{become}install -D -m 0644 {bundle_dir}/systemd/{directory}/{DROPIN_FILE_NAME} "
            f"/etc/systemd/system/{directory}/{DROPIN_FILE_NAME}"
            for directory, _, _ in DROPINS
        ),
        # Which CPUs the slices and any busy-polling strategies run on.
        *cpu_isolation.install_commands(services_config, become, bundle_dir),
        f"{become}install -D -m 0644 {bundle_dir}/etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME} "
        f"/etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME}",
        f"{become}systemd-tmpfiles --create /etc/tmpfiles.d/{WALLET_LOCK_TMPFILES_NAME}",
        f"{become}systemctl daemon-reload",
        f"{become}systemctl enable --now monte-spool-ingest.timer",
        f"{become}systemctl enable --now monte-catalog-upload.timer",
        f"{become}systemctl enable --now monte-manifest-export.timer",
        (
            f"{become}systemctl enable --now {MARKET_STATS_TIMER}"
            if runs_stats
            else retire_market_stats_job_command(become)
        ),
        *(
            f"{become}systemctl enable --now {timer}"
            if services_config.funding_sync
            else f"if test -f /etc/systemd/system/{timer}; then {become}systemctl disable --now {timer}; fi"
            for timer in ("monte-funding-sync.timer", "monte-funding-health.timer")
        ),
        *segment_compaction.install_commands(services_config, become),
        *direct_waker.install_commands(services_config, become),
        enable_recording,
    ]
