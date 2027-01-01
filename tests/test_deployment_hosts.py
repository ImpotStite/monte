from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.deployment.hosts import (
    HostDeployConfig,
    build_host_deploy_plan,
    execute_host_deploy_plan,
    host_config_placeholders,
    main,
)
from monte.deployment.services import DeploymentConfig
from monte.deployment.staging import Staging, local_commit as staging_local_commit

REPO_ROOT = Path(__file__).resolve().parents[1]
STAGE = "/tmp/monte-deploy-test"
BUNDLE = f"{STAGE}/bundle"


def _as_service_user(command: str, user: str = "monte") -> str:
    """Return the command a `sudo -u <user> -H sh -c` wrapper runs."""
    argv = shlex.split(command)
    if argv[:6] != ["sudo", "-u", user, "-H", "sh", "-c"] or len(argv) != 7:
        raise AssertionError(f"not run as {user}: {command}")
    return argv[6]


EXAMPLE = Path(__file__).resolve().parents[1] / "control-repo-example"
EXAMPLE_COLOS = EXAMPLE / "deploy" / "colos.csv"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout


def _control_repo(root: Path, *, host: dict | None = None) -> tuple[Path, Path]:
    """Write a control repo's colos file and one host's configs under ``root``;
    return the host config and services config paths."""
    (root / "deploy").mkdir()
    (root / "deploy" / "colos.csv").write_text(EXAMPLE_COLOS.read_text(), encoding="utf-8")
    folder = root / "deploy" / "hosts" / "fal0"
    folder.mkdir(parents=True)
    host_path = folder / "production-host.json"
    services_path = folder / "production-services.json"
    host_path.write_text(
        json.dumps(host or {"host": "host.example.com", "bootstrap": False, "build_release": False}),
        encoding="utf-8",
    )
    services_path.write_text(
        json.dumps({"repo_path": "/srv/monte", "colo": "fal"}), encoding="utf-8"
    )
    return host_path, services_path


class DeploymentHostsTests(unittest.TestCase):
    def test_build_host_deploy_plan_bootstraps_and_installs_services(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "user": "monte",
                "group": "monte",
                "market_data_root": "/data/market_data",
                "catalog_root": "/data/catalog",
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/monte/rclone.conf",
                "market_stats_job": {
                    "enabled": True,
                    "output_root": "/data/hourly-market-stats",
                },
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        host = HostDeployConfig.from_dict(
            {
                "host": "203.0.113.10",
                "ssh_user": "root",
                "ssh_args": ["-o", "BatchMode=yes"],
                "repo_url": "git@example.com:team/monte.git",
                "branch": "main",
                "git_ssh_command": "ssh -i ~/.ssh/monte-deploy -o IdentitiesOnly=yes",
                "local_rclone_config_path": "rclone.conf",
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="deploy/production-services.json",
            staging_token="test",
        )

        descriptions = [action.description for action in plan.actions]
        self.assertEqual(
            descriptions,
            [
                "bootstrap host packages and directories",
                "checkout monte repository",
                "check host checkout is at the bundle's commit",
                "create local staging directory",
                "generate services bundle",
                "create private staging directory",
                "upload production services config",
                "install production services config",
                "upload rclone config",
                "install rclone config",
                "build release binaries",
                "upload services bundle",
                "install systemd services",
            ],
        )
        self.assertEqual(
            [action.description for action in plan.cleanup],
            ["remove private staging directory", "remove local staging directory"],
        )
        bootstrap = plan.actions[0].argv[-1]
        self.assertIn("apt-get update", bootstrap)
        # Upgrading nats-server would restart it under live strategies.
        self.assertIn("apt-get install -y --no-upgrade ", bootstrap)
        self.assertIn("postgresql-client", bootstrap)
        self.assertIn("/data/hourly-market-stats", bootstrap)
        self.assertIn("/data/historical_outputs", bootstrap)
        for command in ("install -d -m 0755", "chown -R monte:monte"):
            self.assertRegex(bootstrap, rf"{command} [^&]*/data/monte-stats-catalog\b")
        # The service user owns the checkout, even when root deploys, and the
        # toolchain lives in that user's home, which older users may lack.
        self.assertIn("chown -R monte:monte /srv/monte", bootstrap)
        self.assertIn(
            'install -d -m 0750 -o monte -g monte "$(getent passwd monte | cut -d: -f6)"',
            bootstrap,
        )
        self.assertIn(
            "sudo -u monte -H sh -c "
            + shlex.quote(
                '(if [ ! -x "$HOME/.cargo/bin/rustup" ]; then '
                "curl https://sh.rustup.rs -sSf | sh -s -- -y --no-modify-path "
                "--default-toolchain 1.95.0; fi) && "
                "($HOME/.cargo/bin/rustup toolchain install 1.95.0) && "
                "($HOME/.cargo/bin/rustup default 1.95.0)"
            ),
            bootstrap,
        )
        self.assertIn("/data/catalog", bootstrap)
        self.assertIn("/data/monte-segment-spool", bootstrap)
        # needrestart leaves monte services and NATS alone: a strategy would
        # come back up Stopped, or shut down without NATS, and a recorder
        # would split its segments.
        self.assertIn(
            "if [ -d /etc/needrestart/conf.d ]; then printf %s "
            + shlex.quote(
                "# Never restart monte services automatically after package upgrades.\n"
                "# Strategies come back up Stopped, and recording splits segments mid-window;\n"
                "# restart what a rebuild replaced yourself instead.\n"
                "$nrconf{override_rc}->{qr(^monte-)} = 0;\n"
                "# Restarting NATS shuts down every live strategy.\n"
                "$nrconf{override_rc}->{qr(^nats-server)} = 0;\n"
            )
            + " | tee /etc/needrestart/conf.d/monte.conf >/dev/null; fi",
            bootstrap,
        )
        # NATS carries the live stream. Its GOMAXPROCS drop-in is written only
        # where there is none, and its config only while it is the package's
        # stock file, so a re-run never restarts a running server.
        self.assertIn("nats-server", bootstrap.split("apt-get install -y", 1)[1].split(")", 1)[0])
        from monte.deployment.nats_server import NATS_SERVER_CONF

        self.assertIn(
            "dpkg -s nats-server >/dev/null && "
            "if [ ! -e /etc/systemd/system/nats-server.service.d/gomaxprocs.conf ]; then "
            "install -d -m 0755 /etc/systemd/system/nats-server.service.d && "
            "printf %s '[Service]\nEnvironment=GOMAXPROCS=2\n' | "
            "tee /etc/systemd/system/nats-server.service.d/gomaxprocs.conf >/dev/null && "
            "systemctl daemon-reload; fi && "
            "if ! dpkg -V nats-server | grep -q ' /etc/nats-server.conf$'; then "
            f"printf %s {shlex.quote(NATS_SERVER_CONF)} | "
            "tee /etc/nats-server.conf >/dev/null && "
            "chown root:nats /etc/nats-server.conf && "
            "chmod 0640 /etc/nats-server.conf && "
            "systemctl restart nats-server; fi && systemctl enable --now nats-server",
            bootstrap,
        )

        checkout = _as_service_user(plan.actions[1].argv[-1])
        self.assertIn("GIT_SSH_COMMAND='ssh -i ~/.ssh/monte-deploy -o IdentitiesOnly=yes' git clone --branch main", checkout)
        self.assertIn("/srv/monte", checkout)
        self.assertIn("git config core.sshCommand 'ssh -i ~/.ssh/monte-deploy -o IdentitiesOnly=yes'", checkout)

        upload = plan.actions[6].argv
        self.assertEqual(upload[0], "scp")
        self.assertIn("deploy/production-services.json", upload)
        self.assertEqual(upload[-1], f"root@203.0.113.10:{STAGE}/production-services.json")

        build = _as_service_user(plan.actions[10].argv[-1])
        self.assertEqual(
            build,
            "cd /srv/monte && ($HOME/.cargo/bin/rustup default 1.95.0) && "
            "(scripts/deployment/build-release.sh)",
        )

        install = plan.actions[12].argv[-1]
        self.assertIn(
            f"install -m 0755 {BUNDLE}/bin/monte-hourly-market-stats.sh /opt/monte/bin/monte-hourly-market-stats.sh",
            install,
        )
        self.assertIn(
            f"install -m 0755 {BUNDLE}/bin/monte-manifest-export.sh /opt/monte/bin/monte-manifest-export.sh",
            install,
        )
        # The CPU weight drop-ins go in before the reload that applies them.
        for dropin in (
            "monte-strategy-.service.d",
            "nats-server.service.d",
            "user.slice.d",
        ):
            command = (
                f"install -D -m 0644 {BUNDLE}/systemd/{dropin}/cpu-weight.conf "
                f"/etc/systemd/system/{dropin}/cpu-weight.conf"
            )
            self.assertIn(command, install)
            self.assertLess(
                install.index(command),
                install.index("systemctl daemon-reload", install.index(command)),
            )
        tmpfiles_install = (
            f"install -D -m 0644 {BUNDLE}/etc/tmpfiles.d/monte-wallets.conf "
            "/etc/tmpfiles.d/monte-wallets.conf"
        )
        tmpfiles_create = "systemd-tmpfiles --create /etc/tmpfiles.d/monte-wallets.conf"
        self.assertIn(tmpfiles_install, install)
        self.assertIn(tmpfiles_create, install)
        self.assertLess(install.index(tmpfiles_install), install.index(tmpfiles_create))
        self.assertLess(
            install.index(tmpfiles_create),
            install.index("systemctl daemon-reload", install.index(tmpfiles_create)),
        )
        self.assertIn("systemctl enable --now monte-spool-ingest.timer", install)
        self.assertIn(f"install -m 0755 {BUNDLE}/bin/monte-spool-ingest.sh /opt/monte/bin/monte-spool-ingest.sh", install)
        self.assertIn("systemctl enable --now monte-catalog-upload.timer", install)
        self.assertIn("systemctl enable --now monte-manifest-export.timer", install)
        self.assertIn("systemctl enable --now monte-hourly-market-stats.timer", install)
        self.assertIn("systemctl enable monte-recorder-coinbase.service", install)
        self.assertIn("systemctl restart monte-recorder-coinbase.service", install)

    def test_install_starts_the_compactor_before_recorders_restart_into_its_spool(self) -> None:
        def install_command(enabled: bool) -> str:
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "segment_compaction": {"enabled": enabled},
                        "recorders": [
                            {
                                "name": "coinbase",
                                "binary": "coinbase_recorder",
                                "instruments": [{"product_id": "MON-USD"}],
                            }
                        ],
                    }
                ),
                services_config_path="production-services.json",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "install systemd services"
            )

        install = install_command(True)
        self.assertIn(
            "install -d -m 0755 -o monte -g monte /data/monte-compaction-spool", install
        )
        self.assertLess(
            install.index("systemctl restart monte-segment-compactor.service"),
            install.index("systemctl restart monte-recorder-coinbase.service"),
        )
        self.assertNotIn("monte-segment-compactor", install_command(False))

    def test_install_checks_the_host_cpus_then_isolates_them_before_reloading(self) -> None:
        def install_command(isolation) -> str:
            recorder = {
                "name": "binance-perp",
                "binary": "binance_recorder",
                "extra_env": {"BINANCE_CATEGORY": "perp"},
                "instruments": [{"category": "perp", "symbol": "BTCUSDT"}],
            }
            data = {"repo_path": "/srv/monte", "colo": "fal", "recorders": [recorder]}
            if isolation is not None:
                recorder["busy_poll_cpu"] = 7
                data["cpu_isolation"] = isolation
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(data),
                services_config_path="production-services.json",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "install systemd services"
            )

        install = install_command(
            {
                "cpu_count": 8,
                "isolated_cpus": [6, 7],
                "strategies": {"monte-strategy-example-00001.service": 6},
            }
        )
        check = '[ "$(nproc --all)" = 8 ]'
        self.assertIn(check, install)
        self.assertLess(install.index(check), install.index("install -d -m 0755 /opt/monte/bin"))
        for directory in (
            "system.slice.d",
            "user.slice.d",
            "init.scope.d",
            "monte-strategy-example-00001.service.d",
        ):
            target = f"/etc/systemd/system/{directory}/cpu-isolation.conf"
            self.assertIn(target, install)
            self.assertLess(install.index(target), install.index("systemctl daemon-reload"))
        # Without isolation the slice drop-ins still go out, empty, and
        # nothing checks the CPUs.
        install = install_command(None)
        self.assertNotIn("nproc", install)
        self.assertIn("/etc/systemd/system/system.slice.d/cpu-isolation.conf", install)

    def test_install_puts_recorded_instruments_files_where_units_read_them(self) -> None:
        def install_command(instruments: object) -> str:
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "kuru2",
                                "binary": "kuru2_recorder",
                                "instruments": instruments,
                            }
                        ],
                    }
                ),
                services_config_path="production-services.json",
                staging_token="test",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "install systemd services"
            )

        listed = install_command([{"market_address": "0xc9de"}])
        copy = (
            f"install -m 0644 {BUNDLE}/etc/recorded-instruments/kuru2.json "
            "/etc/monte/recorded-instruments/"
        )
        self.assertIn(copy, listed)
        self.assertLess(listed.index(copy), listed.index("systemctl restart"))

    def test_host_config_rejects_the_renamed_enable_capture_services_key(self) -> None:
        with self.assertRaisesRegex(ValueError, "renamed to enable_recorders"):
            HostDeployConfig.from_dict(
                {"host": "host.example.com", "enable_capture_services": False}
            )

    def test_host_config_rejects_the_removed_bundle_dir_key(self) -> None:
        with self.assertRaisesRegex(ValueError, "bundle_dir was removed"):
            HostDeployConfig.from_dict(
                {"host": "host.example.com", "bundle_dir": "/tmp/monte-production-services"}
            )

    def _recording_plan(self, **kwargs: object):
        return build_host_deploy_plan(
            host_config=HostDeployConfig.from_dict(
                {
                    "host": "prod.example.com",
                    "repo_url": "git@example.com:team/monte.git",
                    "local_rclone_config_path": "/secrets/rclone.conf",
                }
            ),
            services_config=DeploymentConfig.from_file(
                REPO_ROOT / "control-repo-example/deploy/hosts/fal0/production-services.json"
            ),
            services_config_path=str(REPO_ROOT / "control-repo-example/deploy/hosts/fal0/production-services.json"),
            **kwargs,
        )

    def test_root_runs_no_code_from_the_checkout_the_service_user_owns(self) -> None:
        plan = self._recording_plan()

        # The bundle is generated by the operator's checkout, on the machine
        # running the plan, from the config the plan uploads.
        generate = next(a for a in plan.actions if a.description == "generate services bundle")
        self.assertEqual(generate.kind, "local")
        self.assertEqual(
            generate.argv[1:4],
            (str(REPO_ROOT / "scripts/deployment/services.py"), "generate", "--config"),
        )
        for action in plan.actions:
            if action.kind != "ssh":
                continue
            with self.subTest(action=action.description):
                command = action.argv[-1]
                if command.startswith("sudo -u monte -H sh -c"):
                    continue  # the service user's own pull and build
                self.assertNotIn("services.py", command)
                self.assertNotIn("PYTHONPATH", command)
                self.assertNotIn("cd /srv/monte", command)

    def test_root_installs_staged_files_by_name_from_a_private_directory(self) -> None:
        plan = self._recording_plan()
        actions = {action.description: action for action in plan.actions}

        create = actions["create private staging directory"].argv[-1]
        match = re.fullmatch(r"mkdir -m 0700 (/tmp/monte-deploy-[0-9a-f]{32})", create)
        self.assertIsNotNone(match, create)
        stage = match.group(1)
        # Each plan gets its own unguessable directory.
        other = next(
            action
            for action in self._recording_plan().actions
            if action.description == "create private staging directory"
        )
        self.assertNotIn(stage, other.argv[-1])

        for description in (
            "upload production services config",
            "upload rclone config",
            "upload services bundle",
        ):
            self.assertTrue(
                actions[description].argv[-1].startswith(f"root@prod.example.com:{stage}/"),
                description,
            )
        # Each credential is removed once installed, even when its install fails.
        for description, name in (
            ("install production services config", "production-services.json"),
            ("install rclone config", "rclone.conf"),
        ):
            self.assertTrue(
                actions[description].argv[-1].endswith(
                    f"; status=$?; rm -f {stage}/{name}; exit $status"
                ),
                description,
            )

        self.assertIn(
            f"install -m 0600 -o monte -g monte {stage}/rclone.conf /etc/monte/rclone.conf",
            actions["install rclone config"].argv[-1],
        )

        install = actions["install systemd services"].argv[-1]
        self.assertTrue(install.startswith(f"((chown -R root:root {stage}) && "))
        self.assertTrue(install.endswith(f"; status=$?; rm -rf {stage}; exit $status"))
        self.assertIn(
            f"test -f /etc/monte/monte.env || install -m 0600 -o root -g root "
            f"{stage}/bundle/etc/monte.env.example /etc/monte/monte.env",
            install,
        )
        self.assertIn(
            "chown root:root /etc/monte/monte.env && chmod 0600 /etc/monte/monte.env",
            install,
        )
        # Every file is named exactly; nothing is globbed.
        self.assertEqual(re.findall(r"\S*\*\S*", install), [])
        self.assertIn(
            f"{stage}/bundle/systemd/monte-recorder-coinbase.service "
            f"{stage}/bundle/systemd/monte-recorder-crystal.service",
            install,
        )
        self.assertIn(f"{stage}/bundle/etc/recorded-instruments/kuru2.json", install)
        self.assertNotIn("/tmp/monte-production-services", " ".join(
            " ".join(action.argv) for action in plan.actions
        ))

    def test_generated_bundle_holds_every_file_the_install_names(self) -> None:
        token = f"test-{os.getpid()}-{id(self)}"
        plan = self._recording_plan(staging_token=token)
        actions = {action.description: action for action in plan.actions}
        stage = f"/tmp/monte-deploy-{token}"
        local_stage = actions["create local staging directory"].argv[-1]
        self.addCleanup(subprocess.run, ["rm", "-rf", local_stage], check=False)

        for description in ("create local staging directory", "generate services bundle"):
            subprocess.run(actions[description].argv, check=True, capture_output=True)
        self.assertEqual(os.stat(local_stage).st_mode & 0o777, 0o700)

        install = actions["install systemd services"].argv[-1]
        named = sorted(set(re.findall(rf"{re.escape(stage)}/bundle/(\S+)", install)))
        self.assertGreater(len(named), 20)
        for path in named:
            self.assertTrue((Path(local_stage) / "bundle" / path).is_file(), path)
        # And every unit the bundle has is installed.
        units = {
            path.name
            for path in (Path(local_stage) / "bundle" / "systemd").iterdir()
            if path.is_file()
        }
        self.assertEqual(units, {Path(path).name for path in named if path.startswith("systemd/")
                                 and path.count("/") == 1})

    def test_local_and_remote_staging_never_share_a_path(self) -> None:
        # Deploying to the machine running the plan puts both under /tmp.
        saved = tempfile.tempdir
        tempfile.tempdir = "/tmp"
        try:
            stage = Staging.create("same")
        finally:
            tempfile.tempdir = saved
        self.assertEqual(stage.local_dir, "/tmp/monte-bundle-same")
        self.assertEqual(stage.remote_dir, "/tmp/monte-deploy-same")

    def test_refuses_to_install_units_from_another_commit_than_the_host_checkout(self) -> None:
        plan = self._recording_plan(bundle_commit="a" * 40)
        descriptions = [action.description for action in plan.actions]
        check_index = descriptions.index("check host checkout is at the bundle's commit")
        # Right after the checkout, before anything is generated or uploaded.
        self.assertEqual(descriptions[check_index - 1], "checkout monte repository")
        self.assertLess(check_index, descriptions.index("generate services bundle"))
        check = _as_service_user(plan.actions[check_index].argv[-1])

        with TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(
                ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com",
                 "commit", "-q", "--allow-empty", "-m", "one"],
                check=True,
            )
            head = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "HEAD"],
                check=True, capture_output=True, text=True,
            ).stdout.strip()

            def run(commit: str) -> subprocess.CompletedProcess[str]:
                command = check.replace("/srv/monte", str(repo)).replace("a" * 40, commit)
                return subprocess.run(["sh", "-c", command], capture_output=True, text=True)

            same = run(head)
            self.assertEqual(same.returncode, 0, same.stderr)
            other = run("b" * 40)
            self.assertEqual(other.returncode, 1)
            self.assertIn(f"host checkout is at {head}", other.stderr)
            self.assertIn("--allow-commit-mismatch", other.stderr)

        # The bundle commit defaults to this checkout's HEAD.
        default = next(
            action.argv[-1]
            for action in self._recording_plan().actions
            if action.description == "check host checkout is at the bundle's commit"
        )
        self.assertIn(staging_local_commit(), default)
        unchecked = self._recording_plan(check_commit=False)
        self.assertNotIn(
            "check host checkout is at the bundle's commit",
            [action.description for action in unchecked.actions],
        )

    def test_checkout_follows_a_changed_repo_url(self) -> None:
        with TemporaryDirectory() as tmp:
            old, new, checkout = (Path(tmp) / name for name in ("old", "new", "checkout"))
            author = ("-c", "user.name=t", "-c", "user.email=t@example.com")
            old.mkdir()
            _git(old, "init", "-q", "-b", "main")
            _git(old, *author, "commit", "-q", "--allow-empty", "-m", "old")
            _git(old, "clone", "-q", ".", str(new))
            _git(new, *author, "commit", "-q", "--allow-empty", "-m", "new")
            for repo in (old, new):
                plan = build_host_deploy_plan(
                    host_config=HostDeployConfig.from_dict(
                        {"host": "research.example.com", "repo_url": str(repo), "install_services": False}
                    ),
                    services_config=DeploymentConfig.from_dict({"repo_path": str(checkout), "colo": "fal"}),
                    services_config_path="services.json",
                )
                command = next(
                    action.argv[-1]
                    for action in plan.actions
                    if action.description == "checkout monte repository"
                )
                subprocess.run(["sh", "-c", _as_service_user(command)], check=True, capture_output=True)
            self.assertEqual(_git(checkout, "log", "-1", "--format=%s").strip(), "new")

    def test_cli_can_allow_a_commit_mismatch(self) -> None:
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {"MONTE_CONTROL_REPO": tmp}):
            host_path, services_path = _control_repo(Path(tmp), host={"host": "host.example.com"})
            descriptions = {}
            for flag in ((), ("--allow-commit-mismatch",)):
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    main(
                        [
                            "--host-config", str(host_path),
                            "--services-config", str(services_path),
                            # An explicit colos file may be outside the control repo.
                            "--colos", str(EXAMPLE_COLOS),
                            *flag,
                        ]
                    )
                descriptions[flag] = [
                    action["description"] for action in json.loads(stdout.getvalue())["actions"]
                ]
        check = "check host checkout is at the bundle's commit"
        self.assertIn(check, descriptions[()])
        self.assertNotIn(check, descriptions[("--allow-commit-mismatch",)])

    def test_stats_only_host_does_not_check_recorder_names_it_never_installs(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "rclone_remote": "hetzner:team-bucket",
                "market_stats_job": {"enabled": True},
                "recorders": [
                    {
                        "name": "coin base",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        host = HostDeployConfig.from_dict(
            {"host": "research.example.com", "install_services": False, "market_stats_job": True}
        )
        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
            bundle_commit="a" * 40,
        )
        self.assertEqual(plan.actions[-1].description, "install hourly market stats job")
        with self.assertRaisesRegex(ValueError, "refusing to install"):
            build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "prod.example.com"}),
                services_config=services,
                services_config_path="services.json",
                bundle_commit="a" * 40,
            )

    def test_refuses_a_recorder_name_that_is_not_a_plain_unit_name(self) -> None:
        for name in ("coin base", "../coinbase", "coinbase;reboot"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "refusing to install"):
                build_host_deploy_plan(
                    host_config=HostDeployConfig.from_dict({"host": "prod.example.com"}),
                    services_config=DeploymentConfig.from_dict(
                        {
                            "repo_path": "/srv/monte", "colo": "fal",
                            "recorders": [
                                {
                                    "name": name,
                                    "binary": "coinbase_recorder",
                                    "instruments": [{"product_id": "MON-USD"}],
                                }
                            ],
                        }
                    ),
                    services_config_path="services.json",
                )

    def test_research_host_builds_without_installing_services(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        host = HostDeployConfig.from_dict(
            {
                "host": "research.example.com",
                "repo_url": "git@example.com:team/monte.git",
                "local_rclone_config_path": "/tmp/rclone.conf",
                "install_services": False,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        self.assertEqual(
            [action.description for action in plan.actions],
            [
                "bootstrap host packages and directories",
                "checkout monte repository",
                "create private staging directory",
                "upload rclone config",
                "install rclone config",
                "build release binaries",
            ],
        )
        # With no bundle to follow, the rclone install removes the staging
        # directory, whether or not it succeeds.
        self.assertRegex(
            plan.actions[4].argv[-1],
            r"install -m 0600 -o monte -g monte /tmp/monte-deploy-[0-9a-f]{32}/rclone\.conf /etc/monte/rclone\.conf",
        )
        self.assertRegex(
            plan.actions[4].argv[-1],
            r"; status=\$\?; rm -rf /tmp/monte-deploy-[0-9a-f]{32}; exit \$status$",
        )
        commands = "\n".join(" ".join(action.argv) for action in plan.actions)
        self.assertNotIn("nats", commands)
        self.assertNotIn("systemctl", commands)
        self.assertNotIn("production-services", commands)
        self.assertIn("/srv/monte", plan.actions[0].argv[-1])

    def _stats_services(self, *, enabled: bool = True) -> DeploymentConfig:
        return DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/monte/rclone.conf",
                "market_stats_job": {"enabled": enabled, "database_upload": True},
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )

    def test_research_host_can_run_only_the_stats_job_fetching_its_day(self) -> None:
        host = HostDeployConfig.from_dict(
            {
                "host": "research.example.com",
                "repo_url": "git@example.com:team/monte.git",
                "install_services": False,
                "market_stats_job": True,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=self._stats_services(),
            services_config_path="services.json",
            staging_token="test",
        )

        self.assertEqual(
            [action.description for action in plan.actions],
            [
                "bootstrap host packages and directories",
                "checkout monte repository",
                "check host checkout is at the bundle's commit",
                "create local staging directory",
                "generate services bundle",
                "create private staging directory",
                "upload production services config",
                "install production services config",
                "build release binaries",
                "upload services bundle",
                "install hourly market stats job",
            ],
        )
        generate = plan.actions[4].argv
        self.assertEqual(generate[-2:], ("--market-stats-job", "fetch"))
        install = plan.actions[-1].argv[-1]
        self.assertIn(
            "test -f /etc/monte/monte.env || install -m 0600 -o root -g root "
            f"{BUNDLE}/etc/monte-market-stats.env.example "
            "/etc/monte/monte.env",
            install,
        )
        self.assertIn(
            "chown root:root /etc/monte/monte.env && chmod 0600 /etc/monte/monte.env",
            install,
        )
        self.assertIn("systemctl enable --now monte-hourly-market-stats.timer", install)
        commands = "\n".join(" ".join(action.argv) for action in plan.actions)
        # Still no live stream, recorders, or upload from this host.
        self.assertNotIn("nats", commands)
        self.assertNotIn("recorder", commands)
        self.assertNotIn("catalog-upload", commands)
        self.assertNotIn("spool-ingest", commands)

    def test_research_host_stats_job_needs_it_enabled_in_services(self) -> None:
        host = HostDeployConfig.from_dict(
            {"host": "research.example.com", "install_services": False, "market_stats_job": True}
        )
        with self.assertRaisesRegex(ValueError, "does not enable market_stats_job"):
            build_host_deploy_plan(
                host_config=host,
                services_config=self._stats_services(enabled=False),
                services_config_path="services.json",
            )

    def test_recording_host_turned_off_retires_its_stats_job(self) -> None:
        def install(host_overrides: dict) -> tuple[str, str]:
            host = HostDeployConfig.from_dict({"host": "prod.example.com", **host_overrides})
            plan = build_host_deploy_plan(
                host_config=host,
                services_config=self._stats_services(),
                services_config_path="services.json",
            )
            actions = {action.description: action.argv for action in plan.actions}
            return (
                " ".join(actions["generate services bundle"]),
                actions["install systemd services"][-1],
            )

        generate, default = install({})
        self.assertIn("--market-stats-job config", generate)
        self.assertIn("systemctl enable --now monte-hourly-market-stats.timer", default)

        generate, off = install({"market_stats_job": False})
        self.assertIn("--market-stats-job off", generate)
        self.assertNotIn("bin/monte-hourly-market-stats.sh /opt", off)
        # Units are installed by name from a bundle generated without the job.
        self.assertNotIn("systemd/monte-hourly-market-stats.timer", off)
        self.assertNotIn("enable --now monte-hourly-market-stats.timer", off)
        self.assertIn(
            "if [ -e /etc/systemd/system/monte-hourly-market-stats.timer ]; then "
            "systemctl disable --now monte-hourly-market-stats.timer && rm -f "
            "/etc/systemd/system/monte-hourly-market-stats.timer "
            "/etc/systemd/system/monte-hourly-market-stats.service "
            "/opt/monte/bin/monte-hourly-market-stats.sh && "
            "systemctl daemon-reload; fi",
            off,
        )

    def test_research_host_example_installs_no_services(self) -> None:
        host = HostDeployConfig.from_file(REPO_ROOT / "control-repo-example/deploy/hosts/fal1/research-host.json")
        services = DeploymentConfig.from_file(
            REPO_ROOT / "control-repo-example/deploy/hosts/fal0/production-services.json"
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        self.assertFalse(host.install_services)
        self.assertEqual(plan.actions[-1].description, "build release binaries")
        self.assertNotIn("systemctl", "\n".join(" ".join(a.argv) for a in plan.actions))

    def test_non_root_user_uses_sudo_and_custom_port(self) -> None:
        services = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal"})
        host = HostDeployConfig.from_dict(
            {
                "host": "host.example.com",
                "ssh_user": "deployer",
                "ssh_port": 2222,
                "local_rclone_config_path": "/tmp/rclone.conf",
                "bootstrap": False,
                "build_release": False,
                "enable_recorders": False,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        actions = {action.description: action.argv for action in plan.actions}
        self.assertEqual(
            actions["create private staging directory"][:4],
            ("ssh", "-p", "2222", "deployer@host.example.com"),
        )
        self.assertEqual(actions["upload production services config"][:3], ("scp", "-P", "2222"))
        self.assertEqual(actions["upload services bundle"][:4], ("scp", "-P", "2222", "-r"))
        install_config = actions["install production services config"]
        self.assertEqual(install_config[:3], ("ssh", "-p", "2222"))
        self.assertIn("deployer@host.example.com", install_config)
        self.assertIn("sudo install", install_config[-1])
        self.assertRegex(
            actions["install rclone config"][-1],
            r"sudo install -m 0600 -o monte -g monte /tmp/monte-deploy-[0-9a-f]{32}/rclone\.conf /etc/monte/rclone\.conf",
        )
        # The SSH user made the staging directory, but root takes it before
        # installing from it, and removes it after.
        install = actions["install systemd services"][-1]
        self.assertTrue(install.startswith("((sudo chown -R root:root /tmp/monte-deploy-"))
        self.assertRegex(
            install,
            r"sudo test -f /etc/monte/monte\.env \|\| sudo install -m 0600 -o root -g root "
            r"/tmp/monte-deploy-[0-9a-f]{32}/bundle/etc/monte\.env\.example /etc/monte/monte\.env",
        )
        self.assertIn(
            "sudo chown root:root /etc/monte/monte.env && sudo chmod 0600 /etc/monte/monte.env",
            install,
        )
        self.assertRegex(install, r"; sudo rm -rf /tmp/monte-deploy-[0-9a-f]{32}; exit \$status$")

        bootstrap_host = HostDeployConfig.from_dict(
            {
                "host": "host.example.com",
                "ssh_user": "deployer",
                "repo_url": "git@example.com:team/monte.git",
            }
        )
        bootstrap_plan = build_host_deploy_plan(
            host_config=bootstrap_host,
            services_config=services,
            services_config_path="services.json",
        )
        self.assertIn("sudo chown -R monte:monte /srv/monte", bootstrap_plan.actions[0].argv[-1])
        _as_service_user(bootstrap_plan.actions[1].argv[-1])

    def test_custom_service_user_and_group_and_stats_sudo_permissions(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "user": "svcuser",
                "group": "svcgroup",
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/monte/rclone.conf",
                "market_stats_job": {"enabled": True, "database_upload": True},
            }
        )
        host = HostDeployConfig.from_dict(
            {
                "host": "prod.example.com",
                "local_rclone_config_path": "/tmp/rclone.conf",
                "bootstrap": False,
                "build_release": False,
                "enable_recorders": False,
            }
        )
        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )
        actions = {action.description: action.argv[-1] for action in plan.actions}
        self.assertRegex(
            actions["install rclone config"],
            r"install -m 0600 -o svcuser -g svcgroup /tmp/monte-deploy-[0-9a-f]{32}/rclone\.conf /etc/monte/rclone\.conf",
        )
        self.assertRegex(
            actions["install systemd services"],
            r"test -f /etc/monte/monte\.env \|\| install -m 0600 -o root -g root "
            r"/tmp/monte-deploy-[0-9a-f]{32}/bundle/etc/monte\.env\.example /etc/monte/monte\.env",
        )
        self.assertIn(
            "chown root:root /etc/monte/monte.env && chmod 0600 /etc/monte/monte.env",
            actions["install systemd services"],
        )

        stats_host = HostDeployConfig.from_dict(
            {
                "host": "research.example.com",
                "ssh_user": "deployer",
                "install_services": False,
                "market_stats_job": True,
                "bootstrap": False,
                "build_release": False,
            }
        )
        stats_plan = build_host_deploy_plan(
            host_config=stats_host,
            services_config=services,
            services_config_path="services.json",
        )
        stats_install = stats_plan.actions[-1].argv[-1]
        self.assertRegex(
            stats_install,
            r"sudo test -f /etc/monte/monte\.env \|\| sudo install -m 0600 -o root -g root "
            r"/tmp/monte-deploy-[0-9a-f]{32}/bundle/etc/monte-market-stats\.env\.example /etc/monte/monte\.env",
        )
        self.assertIn(
            "sudo chown root:root /etc/monte/monte.env && sudo chmod 0600 /etc/monte/monte.env",
            stats_install,
        )

    def test_build_release_script_builds_every_service_binary_package(self) -> None:
        script = REPO_ROOT / "scripts" / "deployment" / "build-release.sh"
        text = script.read_text(encoding="utf-8")
        for package in (
            "monte-market-data",
            "monte-market-data-recorder",
            "monte-market-data-backfill",
            "monte-signal-sampling",
            "monte-runtime",
            "monte-live-viewer",
        ):
            self.assertRegex(text, rf'-p {re.escape(package)}[\s"]')
        self.assertIn("refusing to build as root", text)

        if os.geteuid() == 0:
            return  # the script refuses root before it reads its arguments
        result = subprocess.run(
            [str(script), "--bogus"], capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("usage: build-release.sh [--pull]", result.stderr)

    def test_execute_host_deploy_plan_runs_each_action(self) -> None:
        services = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal"})
        host = HostDeployConfig.from_dict(
            {
                "host": "203.0.113.10",
                "bootstrap": False,
                "build_release": False,
            }
        )
        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )
        calls: list[list[str]] = []

        def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
            calls.append(argv)
            return subprocess.CompletedProcess(argv, 0, "", "")

        results = execute_host_deploy_plan(plan, runner=fake_runner)

        self.assertEqual(len(results), len(plan.actions))
        self.assertEqual(
            calls, [list(action.argv) for action in (*plan.actions, *plan.cleanup)]
        )

    def test_a_failed_run_still_removes_its_staging_directories(self) -> None:
        plan = self._recording_plan(bundle_commit="0" * 40)
        failing = next(
            action.argv for action in plan.actions if action.description == "upload rclone config"
        )
        calls: list[list[str]] = []

        def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
            calls.append(argv)
            if argv == list(failing):
                raise subprocess.CalledProcessError(1, argv)
            if argv[:2] == ["rm", "-rf"]:
                raise OSError("a failed cleanup must not replace the run's error")
            return subprocess.CompletedProcess(argv, 0, "", "")

        with self.assertRaises(subprocess.CalledProcessError):
            execute_host_deploy_plan(plan, runner=fake_runner)

        # Nothing after the failure runs, but both cleanups do.
        self.assertEqual(calls[-3], list(failing))
        self.assertEqual(calls[-2:], [list(action.argv) for action in plan.cleanup])
        remote, local = plan.cleanup
        self.assertRegex(remote.argv[-1], r"^rm -rf /tmp/monte-deploy-[0-9a-f]{32}$")
        self.assertEqual(local.argv[:2], ("rm", "-rf"))

    def test_cli_refuses_host_configs_with_example_values(self) -> None:
        host_configs = sorted(EXAMPLE.glob("deploy/hosts/*/*-host.json"))
        self.assertEqual(
            [path.relative_to(EXAMPLE).as_posix() for path in host_configs],
            ["deploy/hosts/fal0/production-host.json", "deploy/hosts/fal1/research-host.json"],
        )
        for host_config in host_configs:
            with self.subTest(host_config=host_config.name), patch.dict(
                os.environ, {"MONTE_CONTROL_REPO": str(EXAMPLE)}
            ):
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit):
                    main(
                        [
                            "--host-config",
                            str(host_config),
                            "--services-config",
                            str(EXAMPLE / "deploy/hosts/fal0/production-services.json"),
                        ]
                    )
                message = stderr.getvalue()
                self.assertIn("still has example values", message)
                self.assertIn("host (203.0.113.", message)
                self.assertIn("repo_url (git@github.com:your-org/", message)
                self.assertIn("local_rclone_config_path (", message)

    def test_a_host_config_file_takes_its_folder_as_the_hosts_alias(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "deploy" / "hosts" / "tok0" / "production-host.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({"host": "198.51.100.7"}), encoding="utf-8")
            config = HostDeployConfig.from_file(path)
        self.assertEqual((config.name, config.label), ("tok0", "tok0 (198.51.100.7)"))
        # Without a folder there is no alias, and plans name the address.
        self.assertEqual(HostDeployConfig.from_dict({"host": "198.51.100.7"}).label, "198.51.100.7")

    def test_host_config_placeholders_accepts_real_values(self) -> None:
        host = HostDeployConfig.from_dict(
            {
                "host": "46.224.0.10",
                "repo_url": "git@github.com:team/monte.git",
                "local_rclone_config_path": "/tmp/rclone.conf",
            }
        )

        self.assertEqual(host_config_placeholders(host), [])

    def test_cli_plan_outputs_actions(self) -> None:
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {"MONTE_CONTROL_REPO": tmp}):
            host_path, services_path = _control_repo(Path(tmp))
            _git(Path(tmp), "init", "-q")
            _git(Path(tmp), "add", ".")
            _git(Path(tmp), "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "configs")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(["--host-config", str(host_path), "--services-config", str(services_path)])

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(
                [action["kind"] for action in payload["actions"][:4]],
                ["ssh", "local", "local", "ssh"],
            )
            # The plan names the control repo commit its configs come from.
            self.assertEqual(payload["control_repo"]["commit"], _git(Path(tmp), "rev-parse", "HEAD").strip())
            self.assertEqual(payload["control_repo"]["uncommitted"], [])
            # The plan names the host by its folder in the control repo.
            self.assertEqual(payload["host"], "fal0 (host.example.com)")

    def _cli_error(self, argv: list[str]) -> str:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit):
            main(argv)
        return stderr.getvalue()

    def test_cli_needs_the_control_repo(self) -> None:
        with TemporaryDirectory() as tmp:
            host_path, services_path = _control_repo(Path(tmp))
            argv = ["--host-config", str(host_path), "--services-config", str(services_path)]
            with patch.dict(os.environ, {"MONTE_CONTROL_REPO": ""}):
                self.assertIn("MONTE_CONTROL_REPO is not set", self._cli_error(argv))
            # Configs from anywhere else are refused, even with a colos file given.
            with TemporaryDirectory() as other, patch.dict(os.environ, {"MONTE_CONTROL_REPO": other}):
                message = self._cli_error([*argv, "--colos", str(EXAMPLE_COLOS)])
                self.assertIn("is not in the control repo", message)

    def test_cli_executes_only_committed_configs(self) -> None:
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {"MONTE_CONTROL_REPO": tmp}):
            root = Path(tmp)
            host_path, services_path = _control_repo(root)
            argv = ["--host-config", str(host_path), "--services-config", str(services_path), "--execute"]
            self.assertIn("is not a git repository with a commit", self._cli_error(argv))

            _git(root, "init", "-q")
            _git(root, "add", "deploy/colos.csv", str(host_path))
            _git(root, "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "configs")
            # The services config was never added, so the plan is refused.
            message = self._cli_error(argv)
            self.assertIn("commit the control repo's changes before deploying", message)
            self.assertIn("production-services.json", message)

            # A dry run still prints the plan, and what is uncommitted.
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                self.assertEqual(main(argv[:-1]), 0)
            uncommitted = json.loads(stdout.getvalue())["control_repo"]["uncommitted"]
            self.assertEqual(len(uncommitted), 1)
            self.assertIn("production-services.json", uncommitted[0])


class EnvFileRootsCheckTests(unittest.TestCase):
    """The env file overrides a unit's own MARKET_DATA_ROOT, so an install
    refuses one left pointing outside the colo's tree."""

    def _check(self, content: str, **services: object) -> subprocess.CompletedProcess[str]:
        from monte.deployment.services import DeploymentConfig
        # Joined as the install joins it: `((` there once read as arithmetic.
        from monte.deployment.hosts import _join_remote_commands
        from monte.deployment.staging import env_file_roots_check

        with tempfile.TemporaryDirectory() as tmp:
            env_file = Path(tmp) / "monte.env"
            env_file.write_text(content, encoding="utf-8")
            config = DeploymentConfig.from_dict(
                {"repo_path": "/srv/monte", "colo": "fal", "env_file": str(env_file), **services}
            )
            return subprocess.run(
                ["bash", "-c", _join_remote_commands([env_file_roots_check(config, ""), "echo next"])], capture_output=True, text=True
            )

    def test_refuses_a_root_from_before_colos(self) -> None:
        result = self._check("MARKET_DATA_ROOT=/data/market_data\n")
        self.assertEqual(result.returncode, 1)
        # The install stops there: nothing after the check runs.
        self.assertNotIn("next", result.stdout)
        self.assertIn("another root than /data/market_data/fal", result.stderr)

    def test_accepts_the_colo_roots_or_none(self) -> None:
        self.assertEqual(
            self._check(
                "MARKET_DATA_ROOT=/data/market_data/fal\n"
                "MONTE_CATALOG_ROOT=/data/monte-catalog/fal\n"
            ).returncode,
            0,
        )
        unset = self._check("AVRO_CODEC=zstandard\n")
        self.assertEqual(unset.returncode, 0)
        self.assertEqual(unset.stdout, "next\n")

    def test_the_last_line_that_sets_a_root_counts(self) -> None:
        old = "MARKET_DATA_ROOT=/data/market_data\n"
        new = "MARKET_DATA_ROOT=/data/market_data/fal\n"
        self.assertEqual(self._check(old + new).stdout, "next\n")
        self.assertEqual(self._check(new + old).returncode, 1)

    def test_refuses_a_spool_the_config_has_moved(self) -> None:
        for key, setting in (
            ("MARKET_DATA_SEGMENT_SPOOL", "segment_spool_root"),
            ("MARKET_DATA_DIAGNOSTIC_SPOOL", "diagnostic_spool_root"),
        ):
            with self.subTest(key=key):
                line = f"{key}=/data/spool\n"
                self.assertEqual(self._check(line, **{setting: "/data/spool"}).stdout, "next\n")
                moved = self._check(line, **{setting: "/fast/spool"})
                self.assertEqual(moved.returncode, 1)
                self.assertIn(f"{key} to another root than /fast/spool", moved.stderr)

    def test_accepts_a_missing_env_file(self) -> None:
        # A first install runs the check before it writes the env file.
        result = self._check("", env_file="/nonexistent/monte.env")
        self.assertEqual(result.returncode, 0)
        self.assertEqual((result.stdout, result.stderr), ("next\n", ""))

    def test_runs_before_anything_is_installed(self) -> None:
        # The ingest script carries the config's spools, and its timer may
        # already be running, so a refused install must not have replaced it.
        from monte.deployment.services import DeploymentConfig
        from monte.deployment.staging import (
            BundleFiles,
            env_file_roots_check,
            install_services_commands,
        )

        config = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal"})
        commands = install_services_commands(
            services_config=config,
            become="",
            enable_recorders=True,
            runs_market_stats_job=False,
            bundle_dir="/tmp/bundle",
            bundle=BundleFiles(units=(), recorded_instruments=()),
        )
        check = commands.index(env_file_roots_check(config, ""))
        first_install = next(
            index for index, command in enumerate(commands) if command.startswith("install ")
        )
        self.assertLess(check, first_install)

    def test_refuses_the_settings_segment_compaction_owns(self) -> None:
        for line in ("MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool", "AVRO_ZSTD_LEVEL=19"):
            with self.subTest(line=line):
                self.assertEqual(self._check(f"{line}\n").stdout, "next\n")
                result = self._check(f"{line}\n", segment_compaction={"enabled": True})
                self.assertEqual(result.returncode, 1)
                self.assertNotIn("next", result.stdout)
                self.assertIn(line.split("=")[0], result.stderr)

    def test_reads_lines_with_blanks_around_the_name_as_systemd_does(self) -> None:
        for blanks in (" {}=", "\t{}=", "{} =", " {} = "):
            with self.subTest(blanks=blanks):
                root = blanks.format("MARKET_DATA_ROOT")
                self.assertEqual(self._check(f"{root}/data/market_data\n").returncode, 1)
                right = self._check(f"{root}/data/market_data/fal\n")
                self.assertEqual((right.stdout, right.stderr), ("next\n", ""))
                level = blanks.format("AVRO_ZSTD_LEVEL") + "19\n"
                owned = self._check(level, segment_compaction={"enabled": True})
                self.assertEqual(owned.returncode, 1)
                socket = blanks.format("MARKET_DATA_DIRECT_SOCKET") + "/tmp/md.sock\n"
                self.assertEqual(self._check(socket).returncode, 1)
                self.assertEqual(self._check(f"#{socket}").stdout, "next\n")

    def test_refuses_a_direct_socket_shared_by_every_recorder(self) -> None:
        # Refused whether or not a recorder has direct_socket: either way, all
        # of them would try to serve this one path.
        recorder = {
            "name": "atlas",
            "binary": "atlas_recorder",
            "instruments": [{"market_id": 0}],
            "direct_socket": True,
        }
        for overrides in ({}, {"recorders": [recorder]}):
            with self.subTest(overrides=overrides):
                result = self._check("MARKET_DATA_DIRECT_SOCKET=/tmp/md.sock\n", **overrides)
                self.assertEqual(result.returncode, 1)
                self.assertNotIn("next", result.stdout)
                self.assertIn("MARKET_DATA_DIRECT_SOCKET", result.stderr)

    def test_refuses_other_direct_settings_shared_by_every_recorder(self) -> None:
        for key, value in (
            ("MARKET_DATA_DIRECT_RING_MIB", "4"),
            ("MARKET_DATA_DIRECT_RING_MIB_OVERRIDES", "BINANCE.BTCUSDTP=16"),
            ("MARKET_DATA_DIRECT_WAKER", "/tmp/waker.sock"),
        ):
            with self.subTest(key=key):
                result = self._check(f"{key}={value}\n")
                self.assertEqual(result.returncode, 1)
                self.assertNotIn("next", result.stdout)
                self.assertIn(f"sets {key},", result.stderr)


class RecorderProgramCheckTests(unittest.TestCase):
    """An install must not restart recorders into a program nobody built."""

    @staticmethod
    def _commands(repo_path: str, *, enable_recorders: bool = True) -> list[str]:
        from monte.deployment.services import DeploymentConfig
        from monte.deployment.staging import BundleFiles, install_services_commands

        config = DeploymentConfig.from_dict(
            {
                "repo_path": repo_path,
                "colo": "fal",
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        return install_services_commands(
            services_config=config,
            become="",
            enable_recorders=enable_recorders,
            runs_market_stats_job=False,
            bundle_dir="/tmp/bundle",
            bundle=BundleFiles(units=(), recorded_instruments=()),
        )

    def test_refuses_until_the_program_is_executable(self) -> None:
        with tempfile.TemporaryDirectory() as repo:
            check = next(c for c in self._commands(repo) if "test -x" in c)
            program = Path(repo) / "target/release/recorder"

            def run() -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["bash", "-c", f"({check}) && (echo next)"], capture_output=True, text=True
                )

            missing = run()
            self.assertEqual((missing.returncode, missing.stdout), (1, ""))
            self.assertIn(f"{program} is missing or not executable", missing.stderr)

            program.parent.mkdir(parents=True)
            program.touch(mode=0o644)
            self.assertEqual(run().returncode, 1)

            program.chmod(0o755)
            built = run()
            self.assertEqual((built.returncode, built.stdout, built.stderr), (0, "next\n", ""))

    def test_runs_before_anything_is_installed(self) -> None:
        commands = self._commands("/srv/monte")
        check = next(i for i, c in enumerate(commands) if "test -x" in c)
        first_install = next(i for i, c in enumerate(commands) if c.startswith("install "))
        self.assertLess(check, first_install)

    def test_skipped_when_the_install_starts_no_recorder(self) -> None:
        commands = self._commands("/srv/monte", enable_recorders=False)
        self.assertFalse(any("test -x" in c for c in commands))


if __name__ == "__main__":
    unittest.main()
