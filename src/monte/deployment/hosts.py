from __future__ import annotations

import argparse
import dataclasses
from dataclasses import dataclass
import ipaddress
import json
from pathlib import Path
import shlex
import subprocess
from typing import Any, Callable

from monte.deployment import staging
from monte.deployment.market_stats_job import install_market_stats_job_commands
from monte.deployment.nats_server import nats_server_command
from monte.deployment.needrestart import needrestart_exclusion_command
from monte.deployment import control_repo
from monte.deployment import cpu_isolation
from monte.deployment.services import DeploymentConfig, colo_errors
from monte.deployment.staging import Staging
from monte._subprocess import (
    as_service_user,
    join_remote_commands as _join_remote_commands,
    join_remote_commands_in_dir as _join_remote_commands_in_dir,
    run_checked as _run_checked,
    scp_to_argv as _subprocess_scp_to_argv,
    ssh_argv as _subprocess_ssh_argv,
)
from monte._config import optional_str as _optional_str

JsonObject = dict[str, Any]
Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
DEFAULT_REMOTE_SERVICES_CONFIG = "/etc/monte/production-services.json"
DEFAULT_REMOTE_RCLONE_CONFIG = "/etc/monte/rclone.conf"
DEFAULT_HISTORICAL_OUTPUT_ROOT = "/data/historical_outputs"
DEFAULT_RUST_TOOLCHAIN = "1.95.0"
# Builds the release binaries services run; see the script for why it refuses root.
BUILD_RELEASE_SCRIPT = "scripts/deployment/build-release.sh"
DEFAULT_PACKAGES = (
    "build-essential",
    "ca-certificates",
    "clang",
    "curl",
    "git",
    "libssl-dev",
    "nats-server",
    "pkg-config",
    "postgresql-client",
    "python3",
    "python3-bcrypt",
    "rclone",
    "sudo",
)

@dataclass(frozen=True)
class HostDeployConfig:
    host: str
    ssh_user: str = "root"
    ssh_port: int = 22
    ssh_args: tuple[str, ...] = ()
    become: str | None = None
    repo_url: str | None = None
    branch: str = "main"
    git_ssh_command: str | None = None
    repo_path: str | None = None
    local_services_config_path: str | None = None
    remote_services_config_path: str = DEFAULT_REMOTE_SERVICES_CONFIG
    local_rclone_config_path: str | None = None
    remote_rclone_config_path: str = DEFAULT_REMOTE_RCLONE_CONFIG
    rust_toolchain: str = DEFAULT_RUST_TOOLCHAIN
    bootstrap: bool = True
    build_release: bool = True
    enable_recorders: bool = True
    # False sets up a research host: the checkout, toolchain, rclone config,
    # and release build, but no NATS server, services config, or systemd units.
    install_services: bool = True
    # Whether this host runs the hourly market stats job, when the services
    # config enables it. Unset, a host runs it where it installs services. A
    # research host that runs it fetches each day from object storage.
    market_stats_job: bool | None = None
    package_names: tuple[str, ...] = DEFAULT_PACKAGES
    # Optional path on the build host to an extension repo's Cargo.toml
    # (passed to build-release.sh --extension-manifest).
    extension_manifest: str | None = None
    # The host's alias: the name of its folder in the control repo
    # (`deploy/hosts/<name>/`), such as `fal0`. Unset for a config not read
    # from a file.
    name: str | None = None

    @classmethod
    def from_file(cls, path: str | Path) -> "HostDeployConfig":
        folder = Path(path).resolve().parent
        with Path(path).open(encoding="utf-8") as handle:
            config = cls.from_dict(json.load(handle), base_dir=folder)
        return dataclasses.replace(config, name=folder.name)

    @property
    def label(self) -> str:
        """The host as plans name it: its alias and address, such as
        `fal0 (203.0.113.10)`, or the address alone without an alias."""
        return f"{self.name} ({self.host})" if self.name else self.host

    @classmethod
    def from_dict(
        cls,
        data: JsonObject,
        *,
        base_dir: Path | None = None,
    ) -> "HostDeployConfig":
        if not isinstance(data, dict):
            raise ValueError("host deploy config must be a JSON object")
        host = data.get("host")
        if not isinstance(host, str) or not host:
            raise ValueError("host is required")
        if "enable_capture_services" in data:
            raise ValueError("enable_capture_services was renamed to enable_recorders")
        if "bundle_dir" in data:
            raise ValueError(
                "bundle_dir was removed: each deploy stages the bundle in a private "
                "directory it creates; delete the key"
            )

        base_dir = base_dir or Path.cwd()
        return cls(
            host=host,
            ssh_user=str(data.get("ssh_user", "root")),
            ssh_port=int(data.get("ssh_port", 22)),
            ssh_args=tuple(str(arg) for arg in data.get("ssh_args", [])),
            become=_optional_str(data.get("become")),
            repo_url=_optional_str(data.get("repo_url")),
            branch=str(data.get("branch", "main")),
            git_ssh_command=_optional_str(data.get("git_ssh_command")),
            repo_path=_optional_str(data.get("repo_path")),
            local_services_config_path=_optional_path_str(
                data.get("local_services_config_path"),
                base_dir=base_dir,
            ),
            remote_services_config_path=str(
                data.get("remote_services_config_path", DEFAULT_REMOTE_SERVICES_CONFIG)
            ),
            local_rclone_config_path=_optional_path_str(
                data.get("local_rclone_config_path"),
                base_dir=base_dir,
            ),
            remote_rclone_config_path=str(
                data.get("remote_rclone_config_path", DEFAULT_REMOTE_RCLONE_CONFIG)
            ),
            rust_toolchain=str(data.get("rust_toolchain", DEFAULT_RUST_TOOLCHAIN)),
            bootstrap=bool(data.get("bootstrap", True)),
            build_release=bool(data.get("build_release", True)),
            enable_recorders=bool(data.get("enable_recorders", True)),
            install_services=bool(data.get("install_services", True)),
            market_stats_job=(
                None
                if data.get("market_stats_job") is None
                else bool(data["market_stats_job"])
            ),
            package_names=tuple(
                str(package)
                for package in data.get("package_names", list(DEFAULT_PACKAGES))
            ),
            extension_manifest=_optional_str(data.get("extension_manifest")),
        )

    @property
    def runs_market_stats_job(self) -> bool:
        if self.market_stats_job is None:
            return self.install_services
        return self.market_stats_job

    @property
    def ssh_target(self) -> str:
        return f"{self.ssh_user}@{self.host}" if self.ssh_user else self.host

    def become_prefix(self) -> str:
        if self.become is not None:
            return f"{self.become} " if self.become else ""
        return "" if self.ssh_user == "root" else "sudo "


@dataclass(frozen=True)
class HostDeployAction:
    kind: str
    description: str
    argv: tuple[str, ...]

    def to_dict(self) -> JsonObject:
        return {
            "kind": self.kind,
            "description": self.description,
            "argv": list(self.argv),
        }


@dataclass(frozen=True)
class HostDeployPlan:
    actions: tuple[HostDeployAction, ...]
    # Run after the actions whether or not they succeed, each best effort:
    # removing staging directories a failed run would otherwise leave.
    cleanup: tuple[HostDeployAction, ...] = ()

    def to_dict(self) -> JsonObject:
        return {
            "actions": [action.to_dict() for action in self.actions],
            "cleanup": [action.to_dict() for action in self.cleanup],
        }


def build_host_deploy_plan(
    *,
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    services_config_path: str | Path | None = None,
    staging_token: str | None = None,
    check_commit: bool = True,
    bundle_commit: str | None = None,
) -> HostDeployPlan:
    """`bundle_commit` is the commit the bundle is generated from, this
    checkout's HEAD unless given (tests). Unless `check_commit` is false, the
    plan stops before generating if the host checkout is at another commit."""
    repo_path = host_config.repo_path or services_config.repo_path
    local_services_config = (
        str(services_config_path)
        if services_config_path is not None
        else host_config.local_services_config_path
    )
    if local_services_config is None:
        raise ValueError("services_config_path or local_services_config_path is required")

    stats_only = (
        not host_config.install_services and host_config.runs_market_stats_job
    )
    if stats_only and not services_config.market_stats_job.enabled:
        raise ValueError(
            "market_stats_job is set on the host, but the services config "
            "does not enable market_stats_job"
        )

    actions: list[HostDeployAction] = []
    if host_config.bootstrap:
        actions.append(
            _ssh_action(
                host_config,
                "bootstrap host packages and directories",
                _bootstrap_command(host_config, services_config, repo_path),
            )
        )

    if host_config.repo_url:
        actions.append(
            _ssh_action(
                host_config,
                "checkout monte repository",
                _repo_checkout_command(host_config, services_config, repo_path),
            )
        )

    # Root installs only what the operator's checkout generated and uploaded
    # into a fresh owner-only directory; see `staging`.
    needs_bundle = host_config.install_services or stats_only
    rclone_config = host_config.local_rclone_config_path
    stage = Staging.create(staging_token) if needs_bundle or rclone_config else None
    stats_mode = (
        "fetch"
        if stats_only
        else "config" if host_config.runs_market_stats_job else "off"
    )
    # Only a host that installs services installs units by name; the stats
    # job installs its own fixed names.
    bundle = (
        staging.bundle_files(services_config, stats_mode)
        if host_config.install_services
        else None
    )
    become = host_config.become_prefix()

    if needs_bundle and check_commit:
        actions.append(
            _ssh_action(
                host_config,
                "check host checkout is at the bundle's commit",
                _as_service_user(
                    services_config,
                    staging.check_commit_command(
                        repo_path, bundle_commit or staging.local_commit()
                    ),
                ),
            )
        )

    if stage is not None and needs_bundle:
        actions.append(
            _local_action(
                "create local staging directory", staging.create_local_dir_argv(stage)
            )
        )
        actions.append(
            _local_action(
                "generate services bundle",
                staging.generate_bundle_argv(stage, local_services_config, stats_mode),
            )
        )
    if stage is not None:
        actions.append(
            _ssh_action(
                host_config,
                "create private staging directory",
                staging.create_remote_dir_command(stage),
            )
        )

    if stage is not None and needs_bundle:
        staged_config = stage.remote(staging.SERVICES_CONFIG_NAME)
        actions.append(
            _upload_action(
                host_config,
                "upload production services config",
                local_services_config,
                staged_config,
            )
        )
        actions.append(
            _ssh_action(
                host_config,
                "install production services config",
                staging.with_cleanup(
                    _install_file_command(
                        host_config,
                        staged_config,
                        host_config.remote_services_config_path,
                        mode="0640",
                        owner="root",
                        group=services_config.group,
                    ),
                    f"rm -f {shlex.quote(staged_config)}",
                ),
            )
        )

    if stage is not None and rclone_config:
        staged_rclone = stage.remote(staging.RCLONE_CONFIG_NAME)
        # With no bundle to follow, the staging directory goes with it.
        cleanup = (
            f"rm -f {shlex.quote(staged_rclone)}"
            if needs_bundle
            else f"rm -rf {shlex.quote(stage.remote_dir)}"
        )
        actions.append(
            _upload_action(
                host_config,
                "upload rclone config",
                rclone_config,
                staged_rclone,
            )
        )
        actions.append(
            _ssh_action(
                host_config,
                "install rclone config",
                staging.with_cleanup(
                    _install_file_command(
                        host_config,
                        staged_rclone,
                        host_config.remote_rclone_config_path,
                        mode="0600",
                        owner=services_config.user,
                        group=services_config.group,
                    ),
                    cleanup,
                ),
            )
        )

    if host_config.build_release:
        build_args: tuple[str, ...] = ()
        if host_config.extension_manifest:
            build_args = ("--extension-manifest", host_config.extension_manifest)
        actions.append(
            _ssh_action(
                host_config,
                "build release binaries",
                _build_release_command(
                    services_config,
                    repo_path,
                    host_config.rust_toolchain,
                    build_args,
                ),
            )
        )

    if stage is not None and needs_bundle:
        actions.append(
            _upload_action(
                host_config,
                "upload services bundle",
                stage.local_bundle,
                stage.remote_bundle,
                recursive=True,
            )
        )
        remote_dir = shlex.quote(stage.remote_dir)
        bundle_dir = shlex.quote(stage.remote_bundle)
        if bundle is not None:
            description = "install systemd services"
            commands = staging.install_services_commands(
                services_config=services_config,
                become=become,
                enable_recorders=host_config.enable_recorders,
                runs_market_stats_job=host_config.runs_market_stats_job,
                bundle_dir=bundle_dir,
                bundle=bundle,
            )
        else:
            description = "install hourly market stats job"
            commands = install_market_stats_job_commands(
                become=become,
                bundle_dir=bundle_dir,
                env_file=shlex.quote(services_config.env_file),
            )
        # Root takes the directory before installing from it, so the SSH
        # user's later writes cannot reach what root installs either.
        install = _join_remote_commands(
            [f"{become}chown -R root:root {remote_dir}", *commands]
        )
        actions.append(
            _ssh_action(
                host_config,
                description,
                staging.with_cleanup(install, f"{become}rm -rf {remote_dir}"),
            )
        )

    cleanup: list[HostDeployAction] = []
    if stage is not None:
        cleanup.append(
            _ssh_action(
                host_config,
                "remove private staging directory",
                staging.remove_remote_dir_command(stage, become),
            )
        )
    if stage is not None and needs_bundle:
        cleanup.append(
            _local_action(
                "remove local staging directory", staging.remove_local_dir_argv(stage)
            )
        )
    return HostDeployPlan(actions=tuple(actions), cleanup=tuple(cleanup))


# The documentation ranges (RFC 5737) the example configs use for `host`.
_DOCUMENTATION_NETWORKS = tuple(
    ipaddress.ip_network(network)
    for network in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24")
)


def host_config_placeholders(host_config: HostDeployConfig) -> list[str]:
    """Return each value still copied from a host config in `control-repo-example/`.

    A run with them fails partway through (the checkout) or, worse, succeeds
    with placeholder rclone credentials that only break later jobs.
    """
    found = []
    try:
        address = ipaddress.ip_address(host_config.host)
    except ValueError:
        address = None
    if address is not None and any(address in net for net in _DOCUMENTATION_NETWORKS):
        found.append(f"host ({host_config.host} is a documentation address)")
    if host_config.repo_url and "your-org" in host_config.repo_url:
        found.append(f"repo_url ({host_config.repo_url})")
    rclone = host_config.local_rclone_config_path
    if rclone and rclone.endswith(".example"):
        found.append(f"local_rclone_config_path ({rclone})")
    return found


def execute_host_deploy_plan(
    plan: HostDeployPlan,
    *,
    runner: Runner | None = None,
) -> list[subprocess.CompletedProcess[str]]:
    runner = runner or _run_checked
    results: list[subprocess.CompletedProcess[str]] = []
    try:
        for action in plan.actions:
            results.append(runner(list(action.argv)))
    finally:
        for action in plan.cleanup:
            try:
                runner(list(action.argv))
            except Exception:  # best effort: keep the actions' own error
                pass
    return results


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    host_config = HostDeployConfig.from_file(args.host_config)
    placeholders = host_config_placeholders(host_config)
    if placeholders:
        parser.error(
            f"{args.host_config} still has example values; set "
            + "; ".join(placeholders)
        )
    try:
        colos = args.colos or control_repo.colos_file()
        control = control_repo.check_deploy_configs(
            [args.host_config, args.services_config],
            also_read=[colos],
            execute=args.execute,
        )
    except ValueError as error:
        parser.error(str(error))
    services_config = DeploymentConfig.from_file(args.services_config)
    # CPU isolation too: a mistake there (two spinning threads on one core,
    # or a core the host lacks) costs the latency it was meant to save.
    errors = colo_errors(services_config, colos) + cpu_isolation.errors(services_config)
    if errors:
        parser.error(f"{args.services_config}: " + "; ".join(errors))
    plan = build_host_deploy_plan(
        host_config=host_config,
        services_config=services_config,
        services_config_path=args.services_config,
        check_commit=not args.allow_commit_mismatch,
    )
    if args.execute:
        results = execute_host_deploy_plan(plan)
        print(
            json.dumps(
                {
                    "host": host_config.label,
                    "completed_actions": len(results),
                    "control_repo_commit": control.commit,
                },
                indent=2,
            )
        )
        return 0
    print(
        json.dumps(
            {"host": host_config.label, **plan.to_dict(), "control_repo": control.to_dict()},
            indent=2,
        )
    )
    return 0


def _bootstrap_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    become = host_config.become_prefix()
    env_become = f"{become}env " if become else "env "
    # A research host runs no live stream, so it gets no NATS server.
    packages = [
        package
        for package in host_config.package_names
        if host_config.install_services
        or package not in ("nats-server", "python3-bcrypt")
    ]
    package_list = " ".join(shlex.quote(package) for package in packages)
    dirs = " ".join(
        shlex.quote(path)
        for path in _bootstrap_dirs(
            services_config=services_config,
            repo_path=repo_path,
        )
    )
    writable_dirs = " ".join(
        shlex.quote(path) for path in _service_writable_dirs(services_config)
    )
    commands = [
        f"{become}apt-get update",
        # Install only what is missing. Upgrading nats-server restarts it, which
        # shuts down every live strategy, and a routine deploy also runs this.
        f"{env_become}DEBIAN_FRONTEND=noninteractive apt-get install -y --no-upgrade {package_list}",
        f"{become}groupadd --system {shlex.quote(services_config.group)} 2>/dev/null || true",
        (
            f"id -u {shlex.quote(services_config.user)} >/dev/null 2>&1 || "
            f"{become}useradd --system --create-home "
            f"--gid {shlex.quote(services_config.group)} "
            f"--shell /usr/sbin/nologin {shlex.quote(services_config.user)}"
        ),
        f"{become}install -d -m 0755 {dirs}",
        (
            f"{become}chown -R "
            f"{shlex.quote(services_config.user)}:{shlex.quote(services_config.group)} "
            f"{writable_dirs}"
        ),
        _service_user_home_command(become, services_config),
        _repo_owner_command(host_config, services_config, repo_path),
        _as_service_user(services_config, _rustup_command(host_config.rust_toolchain)),
        needrestart_exclusion_command(become, nats=host_config.install_services),
    ]
    if host_config.install_services:
        commands.append(nats_server_command(become))
    return _join_remote_commands(commands)


def _as_service_user(services_config: DeploymentConfig, command: str) -> str:
    """Run `command` as the service user, with that user's HOME.

    The service user owns the checkout, its `target/`, the Rust toolchain,
    and the deploy key, so a pull or build by whoever SSHed in, root
    included, never leaves files only root can replace.
    """
    return as_service_user(command, user=services_config.user)


def _service_user_home_command(become: str, services_config: DeploymentConfig) -> str:
    # `useradd --create-home` makes it for a new user; an older one may lack it.
    user = shlex.quote(services_config.user)
    group = shlex.quote(services_config.group)
    return (
        f'{become}install -d -m 0750 -o {user} -g {group} '
        f'"$(getent passwd {user} | cut -d: -f6)"'
    )


def _repo_checkout_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    if host_config.repo_url is None:
        raise ValueError("repo_url is required for checkout")
    repo_url = shlex.quote(host_config.repo_url)
    repo_path_q = shlex.quote(repo_path)
    branch = shlex.quote(host_config.branch)
    git = _git_command(host_config)
    return _as_service_user(
        services_config,
        _join_remote_commands(
            [
                (
                    f"if [ ! -d {repo_path_q}/.git ]; then "
                    f"{git} clone --branch {branch} {repo_url} {repo_path_q}; "
                    f"else cd {repo_path_q} && git remote set-url origin {repo_url} "
                    f"&& {git} fetch origin {branch} "
                    f"&& git checkout {branch} && {git} pull --ff-only origin {branch}; "
                    "fi"
                ),
                (
                    f"cd {repo_path_q} && git config core.sshCommand "
                    f"{shlex.quote(host_config.git_ssh_command)}"
                    if host_config.git_ssh_command
                    else "true"
                ),
            ]
        ),
    )


def _repo_owner_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    # Also hands back anything an earlier pull or build as root left behind.
    return (
        f"{host_config.become_prefix()}chown -R "
        f"{shlex.quote(services_config.user)}:{shlex.quote(services_config.group)} "
        f"{shlex.quote(repo_path)}"
    )


def _build_release_command(
    services_config: DeploymentConfig,
    repo_path: str,
    rust_toolchain: str,
    build_args: tuple[str, ...] = (),
) -> str:
    toolchain = shlex.quote(rust_toolchain)
    return _as_service_user(
        services_config,
        _join_remote_commands_in_dir(
            repo_path,
            [
                f"$HOME/.cargo/bin/rustup default {toolchain}",
                shlex.join((BUILD_RELEASE_SCRIPT, *build_args)),
            ],
        ),
    )


def _git_command(host_config: HostDeployConfig) -> str:
    if not host_config.git_ssh_command:
        return "git"
    return f"GIT_SSH_COMMAND={shlex.quote(host_config.git_ssh_command)} git"


def _bootstrap_dirs(
    *,
    services_config: DeploymentConfig,
    repo_path: str,
) -> set[str]:
    return {
        "/etc/monte",
        "/opt/monte/bin",
        repo_path,
        *_service_writable_dirs(services_config),
    }


def _service_writable_dirs(services_config: DeploymentConfig) -> set[str]:
    dirs = {
        services_config.market_data_root,
        services_config.catalog_root,
        services_config.segment_spool_root,
        services_config.diagnostic_spool_root,
        DEFAULT_HISTORICAL_OUTPUT_ROOT,
    }
    job = services_config.market_stats_job
    if job.enabled:
        dirs.update((job.output_root, job.catalog_root))
    return dirs


def _install_file_command(
    host_config: HostDeployConfig,
    source: str,
    dest: str,
    *,
    mode: str,
    owner: str,
    group: str,
) -> str:
    become = host_config.become_prefix()
    return (
        f"{become}install -m {shlex.quote(mode)} "
        f"-o {shlex.quote(owner)} -g {shlex.quote(group)} "
        f"{shlex.quote(source)} {shlex.quote(dest)}"
    )


def _rustup_command(rust_toolchain: str) -> str:
    toolchain = shlex.quote(rust_toolchain)
    return _join_remote_commands(
        [
            (
                'if [ ! -x "$HOME/.cargo/bin/rustup" ]; then '
                "curl https://sh.rustup.rs -sSf | sh -s -- -y --no-modify-path "
                f"--default-toolchain {toolchain}; "
                "fi"
            ),
            f"$HOME/.cargo/bin/rustup toolchain install {toolchain}",
            f"$HOME/.cargo/bin/rustup default {toolchain}",
        ]
    )


def _ssh_action(
    host_config: HostDeployConfig,
    description: str,
    command: str,
) -> HostDeployAction:
    return HostDeployAction(
        kind="ssh",
        description=description,
        argv=tuple(_ssh_argv(host_config, command)),
    )


def _local_action(description: str, argv: list[str]) -> HostDeployAction:
    return HostDeployAction(kind="local", description=description, argv=tuple(argv))


def _upload_action(
    host_config: HostDeployConfig,
    description: str,
    local_path: str | Path,
    remote_path: str,
    *,
    recursive: bool = False,
) -> HostDeployAction:
    return HostDeployAction(
        kind="upload",
        description=description,
        argv=tuple(_scp_argv(host_config, local_path, remote_path, recursive=recursive)),
    )


def _ssh_argv(host_config: HostDeployConfig, command: str) -> list[str]:
    return _subprocess_ssh_argv(
        host_config.ssh_target,
        command,
        ssh_args=host_config.ssh_args,
        ssh_port=host_config.ssh_port,
    )


def _scp_argv(
    host_config: HostDeployConfig,
    local_path: str | Path,
    remote_path: str,
    *,
    recursive: bool = False,
) -> list[str]:
    return _subprocess_scp_to_argv(
        local_path,
        host_config.ssh_target,
        remote_path,
        ssh_args=host_config.ssh_args,
        ssh_port=host_config.ssh_port,
        compress=False,
        recursive=recursive,
    )


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deployment-hosts",
        description="Plan or execute host bootstrap/install steps for monte services.",
    )
    parser.add_argument(
        "--host-config", required=True, help="host deployment JSON, in the control repo"
    )
    parser.add_argument(
        "--services-config", required=True, help="production services JSON, in the control repo"
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="run the SSH/SCP plan; the configs must be committed in the control repo",
    )
    parser.add_argument(
        "--colos",
        help="the installation's colos file (default: deploy/colos.csv in $MONTE_CONTROL_REPO)",
    )
    parser.add_argument(
        "--allow-commit-mismatch",
        action="store_true",
        help=(
            "install units generated by this checkout even when the host "
            "checkout is at another commit"
        ),
    )
    return parser


def _optional_path_str(value: Any, *, base_dir: Path) -> str | None:
    if value is None:
        return None
    path = Path(str(value))
    if not path.is_absolute():
        path = base_dir / path
    return str(path)


if __name__ == "__main__":
    raise SystemExit(main())
