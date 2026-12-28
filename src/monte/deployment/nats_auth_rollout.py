"""Zero-downtime NATS authorization rollout orchestration and CLI.

See ``docs/operations/nats-server.md`` and ``monte.deployment.nats_auth``.
"""

from __future__ import annotations

import argparse
from dataclasses import replace
import grp
import json
import os
from pathlib import Path
import pwd
import subprocess
import sys
import tempfile
from typing import Any, Collection, Sequence

from monte.deployment.nats_auth import (
    DEFAULT_ENV_DIR,
    DEFAULT_NATS_GROUP,
    DEFAULT_NATS_HTTP,
    DEFAULT_NO_AUTH_USER,
    DEFAULT_SYSTEMD_DIR,
    DEV_READONLY_USER,
    ConnzAuthReport,
    ConnzConnection,
    NatsUserSpec,
    StrategyAuthSpec,
    check_connz_auth,
    discover_strategy_units,
    fetch_connz,
    generate_password,
    hash_password,
    parse_env_file_password,
    probe_unauthenticated_rejected,
    render_nats_server_conf,
    render_unit_dropin,
    render_unit_env_file,
    unit_dropin_path,
    user_env_path,
    users_for_deployment,
    validate_nats_conf,
)
from monte.deployment.nats_server import NATS_SERVER_CONF_PATH
from monte.deployment.services import DeploymentConfig


def _parse_strategy_flag(raw: str) -> StrategyAuthSpec:
    if ":" not in raw:
        raise ValueError(
            f"--strategy must have shape UNIT.service:STRATEGY_ID, got {raw!r}"
        )
    unit_name, strategy_id = raw.split(":", 1)
    return StrategyAuthSpec(strategy_id=strategy_id.strip(), unit_name=unit_name.strip())


def _write_atomic(
    path: Path,
    content: str,
    *,
    mode: int,
    owner: str | None = None,
    group: str | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
        os.chmod(tmp_path, mode)
        if owner is not None or group is not None:
            uid = pwd.getpwnam(owner).pw_uid if owner is not None else -1
            gid = grp.getgrnam(group).gr_gid if group is not None else -1
            os.chown(tmp_path, uid, gid)
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _resolve_nats_group(preferred: str = DEFAULT_NATS_GROUP) -> str | None:
    try:
        grp.getgrnam(preferred)
        return preferred
    except KeyError:
        return None


def _load_or_generate_passwords(
    users: Sequence[NatsUserSpec],
    *,
    env_dir: str,
    rotate_users: Collection[str] = (),
    require_existing: bool = False,
) -> dict[str, str]:
    passwords: dict[str, str] = {}
    for spec in users:
        existing: str | None = None
        if spec.env_var and spec.user not in rotate_users:
            env_file = Path(user_env_path(spec, env_dir))
            if env_file.is_file():
                existing = parse_env_file_password(
                    env_file.read_text(encoding="utf-8"),
                    spec.env_var,
                    spec.user,
                )
        if existing is not None:
            passwords[spec.user] = existing
        elif require_existing:
            raise RuntimeError(
                f"missing credential file for {spec.user} "
                f"({user_env_path(spec, env_dir)}); "
                "run 'prepare' before 'enforce'"
            )
        else:
            passwords[spec.user] = generate_password()
    return passwords


def prepare_rollout(
    config: DeploymentConfig,
    *,
    strategies: Sequence[StrategyAuthSpec] = (),
    conf_path: str = NATS_SERVER_CONF_PATH,
    env_dir: str = DEFAULT_ENV_DIR,
    systemd_dir: str = DEFAULT_SYSTEMD_DIR,
    include_dev_readonly: bool = False,
    rotate_non_strategies: bool = False,
    rotate_strategies: bool = False,
    restart_non_strategies: bool = False,
    execute: bool = False,
) -> dict[str, Any]:
    """Execute (or dry-run) Step 1: install per-unit NATS credentials and drop-ins.

    Leaves ``/etc/nats-server.conf`` open so existing unauthenticated units stay
    up while credentials are rolled out. ``nats-server`` records each
    credentialed client's ``authorized_user`` in ``/connz?auth=1`` even before
    ``authorization`` is enabled, and ``nats-server -t`` validates the target
    config ahead of ``enforce``.
    """
    users = users_for_deployment(
        config, strategies, include_dev_readonly=include_dev_readonly
    )
    warnings = [
        f"{s.unit_name}: ExecStart passes --nats-url which overrides NATS_URL from "
        "EnvironmentFile; remove --nats-url from the unit before restarting it"
        for s in strategies
        if s.has_cli_nats_url
    ]
    # Not by name: `--strategy` accepts units outside `monte-strategy-*`.
    strategy_unit_names = {s.unit_name for s in strategies}
    non_strategy_units = [
        spec.unit
        for spec in users
        if spec.unit is not None and spec.unit not in strategy_unit_names
    ]
    strategy_units = [spec.unit for spec in users if spec.unit in strategy_unit_names]
    rotate_users = [
        spec.user
        for spec in users
        if (rotate_strategies if spec.unit in strategy_unit_names else rotate_non_strategies)
    ]

    summary: dict[str, Any] = {
        "phase": "prepare",
        "execute": execute,
        "conf_path": conf_path,
        "users": [
            {
                "user": spec.user,
                "unit": spec.unit,
                "env_file": user_env_path(spec, env_dir) if spec.env_var else None,
                "dropin": unit_dropin_path(spec.unit, systemd_dir) if spec.unit else None,
                "publish": list(spec.publish),
                "publish_deny": list(spec.publish_deny),
                "subscribe": list(spec.subscribe),
                "subscribe_deny": list(spec.subscribe_deny),
                "allow_responses": spec.allow_responses,
            }
            for spec in users
        ],
        "non_strategy_units": non_strategy_units,
        "strategy_units": strategy_units,
        "rotate_users": rotate_users,
        "warnings": warnings,
    }
    if not execute:
        return summary

    passwords = _load_or_generate_passwords(
        users, env_dir=env_dir, rotate_users=rotate_users
    )
    password_hashes = {user: hash_password(pw) for user, pw in passwords.items()}
    target_conf = render_nats_server_conf(
        users,
        password_hashes,
        include_no_auth_user=False,
    )
    validate_nats_conf(target_conf)

    for spec in users:
        if not spec.env_var:
            continue
        _write_atomic(
            Path(user_env_path(spec, env_dir)),
            render_unit_env_file(spec, passwords[spec.user]),
            mode=0o600,
            owner="root" if os.geteuid() == 0 else None,
            group="root" if os.geteuid() == 0 else None,
        )
        if spec.unit:
            _write_atomic(
                Path(unit_dropin_path(spec.unit, systemd_dir)),
                render_unit_dropin(spec.unit, env_dir=env_dir),
                mode=0o644,
                owner="root" if os.geteuid() == 0 else None,
                group="root" if os.geteuid() == 0 else None,
            )

    subprocess.run(["systemctl", "daemon-reload"], check=True)

    restarted: list[str] = []
    if restart_non_strategies and non_strategy_units:
        for unit in non_strategy_units:
            active = subprocess.run(
                ["systemctl", "is-active", "--quiet", unit], check=False
            )
            if active.returncode == 0:
                subprocess.run(["systemctl", "restart", unit], check=True)
                restarted.append(unit)
    summary["restarted_units"] = restarted
    return summary


def _describe_disconnects(
    report: ConnzAuthReport, unlisted: Sequence[ConnzConnection]
) -> str:
    """List the clients that enabling authorization disconnects, and how to keep each."""
    lines = ["the reload would disconnect these clients:"]
    if report.unauthenticated:
        names = ", ".join(sorted({c.name or f"cid {c.cid}" for c in report.unauthenticated}))
        lines.append(
            f"  {len(report.unauthenticated)} connection(s) unauthenticated or using "
            f"{report.no_auth_user!r} ({names}): restart those units"
        )
    for user in sorted({c.authorized_user or "" for c in unlisted}):
        if user == DEV_READONLY_USER:
            advice = "pass --include-dev-readonly"
        elif user.startswith("strategy-"):
            advice = "pass --discover-strategies or --strategy, or stop its unit"
        else:
            advice = "add its unit to --services-config, or stop it"
        lines.append(f"  {user} is not in the new config: {advice}")
    return "\n".join(lines)


def enforce_rollout(
    config: DeploymentConfig,
    *,
    strategies: Sequence[StrategyAuthSpec] = (),
    conf_path: str = NATS_SERVER_CONF_PATH,
    env_dir: str = DEFAULT_ENV_DIR,
    http_addr: str = DEFAULT_NATS_HTTP,
    no_auth_user: str = DEFAULT_NO_AUTH_USER,
    include_dev_readonly: bool = False,
    force: bool = False,
    execute: bool = False,
) -> dict[str, Any]:
    """Execute (or dry-run) Step 3: verify all clients, enable authorization, reload."""
    users = users_for_deployment(
        config, strategies, include_dev_readonly=include_dev_readonly
    )
    report = check_connz_auth(fetch_connz(http_addr), no_auth_user=no_auth_user)
    summary: dict[str, Any] = {
        "phase": "enforce",
        "execute": execute,
        "conf_path": conf_path,
        "connz": report.to_dict(),
    }
    # The reload also disconnects every user the new config doesn't list.
    listed = {spec.user for spec in users}
    unlisted = [c for c in report.authenticated if c.authorized_user not in listed]
    summary["would_disconnect"] = [
        {"cid": c.cid, "name": c.name, "authorized_user": c.authorized_user}
        for c in (*report.unauthenticated, *unlisted)
    ]
    if summary["would_disconnect"]:
        problems = _describe_disconnects(report, unlisted)
        if not force:
            raise RuntimeError(f"{problems}\nFix these first (or pass --force)")
        print(f"warning: {problems}", file=sys.stderr)
    if not execute:
        return summary

    passwords = _load_or_generate_passwords(
        users, env_dir=env_dir, require_existing=True
    )
    password_hashes = {user: hash_password(pw) for user, pw in passwords.items()}
    conf_text = render_nats_server_conf(
        users,
        password_hashes,
        include_no_auth_user=False,
    )
    validate_nats_conf(conf_text)

    nats_group = _resolve_nats_group()
    _write_atomic(
        Path(conf_path),
        conf_text,
        mode=0o640 if nats_group else 0o644,
        owner="root" if os.geteuid() == 0 else None,
        group=nats_group if os.geteuid() == 0 else None,
    )
    subprocess.run(["systemctl", "reload", "nats-server"], check=True)

    rejected, reply = probe_unauthenticated_rejected()
    summary["unauthenticated_probe_rejected"] = rejected
    summary["unauthenticated_probe_reply"] = reply
    if not rejected:
        raise RuntimeError(
            f"unauthenticated NATS probe was NOT rejected after reload: {reply}"
        )
    return summary


def _collect_strategies(args: argparse.Namespace) -> list[StrategyAuthSpec]:
    """Combine discovered units with explicit ones, whose subjects win for the same unit."""
    explicit: list[StrategyAuthSpec] = []
    if args.strategies_json:
        raw = json.loads(Path(args.strategies_json).read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise ValueError("--strategies-json must contain a JSON array")
        explicit.extend(StrategyAuthSpec.from_dict(item) for item in raw)
    explicit.extend(_parse_strategy_flag(item) for item in args.strategy)
    if not args.discover_strategies:
        return explicit

    discovered = {
        spec.unit_name: spec
        for spec in discover_strategy_units(
            args.systemd_dir,
            strategy_ids={spec.unit_name: spec.strategy_id for spec in explicit},
        )
    }
    strategies: list[StrategyAuthSpec] = []
    for spec in explicit:
        unit = discovered.pop(spec.unit_name, None)
        if unit is not None:
            # Keep what the explicit entry leaves out, such as custom subjects.
            spec = replace(
                unit,
                strategy_id=spec.strategy_id,
                status_subject=spec.status_subject or unit.status_subject,
                control_subject=spec.control_subject or unit.control_subject,
            )
        strategies.append(spec)
    return [*discovered.values(), *strategies]


def _add_common_config_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--services-config",
        required=True,
        help="Path to the host's production-services.json",
    )
    parser.add_argument(
        "--strategy",
        action="append",
        default=[],
        help="Strategy unit and ID as UNIT.service:STRATEGY_ID, for a unit that discovery misses or whose config has no readable ID (repeatable)",
    )
    parser.add_argument(
        "--strategies-json",
        help="Optional JSON array of {unit_name, strategy_id, status_subject?, control_subject?}",
    )
    parser.add_argument(
        "--discover-strategies",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Include every monte-strategy-*.service unit under --systemd-dir (default: on)",
    )
    parser.add_argument(
        "--conf-path",
        default=NATS_SERVER_CONF_PATH,
        help=f"Path to nats-server.conf (default: {NATS_SERVER_CONF_PATH})",
    )
    parser.add_argument(
        "--env-dir",
        default=DEFAULT_ENV_DIR,
        help=f"Directory for per-unit nats-<unit>.env files (default: {DEFAULT_ENV_DIR})",
    )
    parser.add_argument(
        "--systemd-dir",
        default=DEFAULT_SYSTEMD_DIR,
        help=f"Systemd unit directory for drop-ins (default: {DEFAULT_SYSTEMD_DIR})",
    )
    parser.add_argument(
        "--no-auth-user",
        default=DEFAULT_NO_AUTH_USER,
        help=f"Temporary no_auth_user name to treat as unauthenticated (default: {DEFAULT_NO_AUTH_USER})",
    )
    parser.add_argument(
        "--include-dev-readonly",
        action="store_true",
        help="Provision a subscribe-only dev-readonly user (/etc/monte/nats-dev-readonly.env) for read-only developer tunnels",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Provision and roll out NATS authorization without downtime."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    prepare_parser = subparsers.add_parser(
        "prepare",
        help="Step 1: install per-unit NATS credentials and drop-ins (server stays open)",
    )
    _add_common_config_args(prepare_parser)
    prepare_parser.add_argument(
        "--rotate-non-strategies",
        action="store_true",
        help="Replace the passwords of recorders, LiveViewer, and dev-readonly. Once auth is enforced, NATS rejects them until 'enforce' runs, so stop live strategies first",
    )
    prepare_parser.add_argument(
        "--rotate-strategies",
        action="store_true",
        help="Replace the password of every included strategy. Stop the strategies first, and start them again after 'enforce'",
    )
    prepare_parser.add_argument(
        "--restart-non-strategies",
        action="store_true",
        help="Restart active recorder and LiveViewer units after installing credentials (never restarts strategies)",
    )
    prepare_parser.add_argument(
        "--execute",
        action="store_true",
        help="Write credential files/drop-ins and reload systemd (default is dry-run)",
    )

    verify_parser = subparsers.add_parser(
        "verify",
        help="Step 2: check /connz?auth=1 to confirm every client is sending its real user",
    )
    verify_parser.add_argument(
        "--http-addr",
        default=DEFAULT_NATS_HTTP,
        help=f"NATS monitoring address (default: {DEFAULT_NATS_HTTP})",
    )
    verify_parser.add_argument(
        "--no-auth-user",
        default=DEFAULT_NO_AUTH_USER,
        help=f"Temporary no_auth_user name to treat as unauthenticated (default: {DEFAULT_NO_AUTH_USER})",
    )

    enforce_parser = subparsers.add_parser(
        "enforce",
        help="Step 3: verify /connz?auth=1, enable authorization in nats-server.conf, reload, and probe rejection",
    )
    _add_common_config_args(enforce_parser)
    enforce_parser.add_argument(
        "--http-addr",
        default=DEFAULT_NATS_HTTP,
        help=f"NATS monitoring address (default: {DEFAULT_NATS_HTTP})",
    )
    enforce_parser.add_argument(
        "--force",
        action="store_true",
        help="Enable enforcement even if it disconnects clients",
    )
    enforce_parser.add_argument(
        "--execute",
        action="store_true",
        help="Write enforced config and reload nats-server (default is dry-run)",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "verify":
        report = check_connz_auth(
            fetch_connz(args.http_addr), no_auth_user=args.no_auth_user
        )
        print(json.dumps(report.to_dict(), indent=2))
        return 0 if report.ok else 1

    config = DeploymentConfig.from_file(args.services_config)
    try:
        strategies = _collect_strategies(args)
        if args.command == "prepare":
            result = prepare_rollout(
                config,
                strategies=strategies,
                conf_path=args.conf_path,
                env_dir=args.env_dir,
                systemd_dir=args.systemd_dir,
                include_dev_readonly=args.include_dev_readonly,
                rotate_non_strategies=args.rotate_non_strategies,
                rotate_strategies=args.rotate_strategies,
                restart_non_strategies=args.restart_non_strategies,
                execute=args.execute,
            )
        else:
            result = enforce_rollout(
                config,
                strategies=strategies,
                conf_path=args.conf_path,
                env_dir=args.env_dir,
                http_addr=args.http_addr,
                no_auth_user=args.no_auth_user,
                include_dev_readonly=args.include_dev_readonly,
                force=args.force,
                execute=args.execute,
            )
    except (RuntimeError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0
