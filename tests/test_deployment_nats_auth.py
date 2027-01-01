from __future__ import annotations

from contextlib import redirect_stderr
import io
import json
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from monte.deployment import nats_auth, nats_auth_rollout
from monte.deployment.recorded_instruments import NATIVE_ID_RECORDERS
from monte.deployment.services import (
    DATABENTO_DATASETS,
    DeploymentConfig,
    RecorderService,
    ViewerService,
)


def _sample_config(*, viewer_enabled: bool = True) -> DeploymentConfig:
    return DeploymentConfig(
        repo_path="/srv/monte",
        colo="fal",
        recorders=(
            RecorderService(
                name="binance-spot",
                binary="binance_recorder",
                extra_env={"BINANCE_CATEGORY": "spot"},
                instruments=({"category": "spot", "symbol": "BTCUSDT"},),
            ),
            RecorderService(
                name="databento-xnas",
                binary="databento_recorder",
                extra_env={"DATABENTO_DATASET": "XNAS.ITCH", "DATABENTO_SCHEMA": "mbo"},
                instruments=({"raw_symbol": "SPY"},),
            ),
        ),
        viewer_service=ViewerService(enabled=viewer_enabled),
    )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"port {port} did not open within {timeout}s")


def _nats_connect(
    port: int,
    *,
    name: str,
    user: str | None = None,
    password: str | None = None,
) -> tuple[socket.socket, object]:
    sock = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    sock.settimeout(3.0)
    reader = sock.makefile("rb")
    info = reader.readline().decode("utf-8")
    assert info.startswith("INFO "), f"unexpected INFO: {info!r}"
    connect: dict[str, object] = {"verbose": False, "pedantic": False, "name": name}
    if user is not None:
        connect["user"] = user
    if password is not None:
        connect["pass"] = password
    sock.sendall(f"CONNECT {json.dumps(connect)}\r\nPING\r\n".encode("utf-8"))
    reply = reader.readline().decode("utf-8").strip()
    assert reply == "PONG", f"expected PONG for {name}, got {reply!r}"
    return sock, reader


class TestNatsAuthUnit(unittest.TestCase):
    def test_every_recorder_binary_and_databento_dataset_has_nats_venue(self) -> None:
        for binary in NATIVE_ID_RECORDERS:
            if binary == "databento_recorder":
                continue
            self.assertIn(
                binary,
                nats_auth.RECORDER_NATS_VENUES,
                f"{binary} missing from RECORDER_NATS_VENUES",
            )
        for dataset in DATABENTO_DATASETS:
            self.assertIn(
                dataset,
                nats_auth.DATABENTO_DATASET_VENUES,
                f"{dataset} missing from DATABENTO_DATASET_VENUES",
            )

    def test_subject_token_matches_rust_strategy_subjects(self) -> None:
        self.assertEqual(nats_auth.subject_token("My Strategy--1"), "my_strategy_1")
        self.assertEqual(nats_auth.subject_token("--"), "default")
        self.assertEqual(nats_auth.subject_token("A.B"), "a_b")
        self.assertEqual(nats_auth.subject_token("alpha"), "alpha")

    def test_users_for_deployment_builds_recorders_strategies_and_viewer(self) -> None:
        config = _sample_config(viewer_enabled=True)
        strategies = [
            nats_auth.StrategyAuthSpec(
                strategy_id="Alpha-1",
                unit_name="monte-strategy-alpha-1.service",
            ),
            nats_auth.StrategyAuthSpec(
                strategy_id="Beta",
                unit_name="monte-strategy-beta.service",
                status_subject="custom.beta.status",
                control_subject="custom.beta.control",
            ),
        ]
        users = nats_auth.users_for_deployment(config, strategies)
        by_name = {u.user: u for u in users}

        self.assertEqual(
            set(by_name),
            {
                "recorder-binance-spot",
                "recorder-databento-xnas",
                "strategy-alpha_1",
                "strategy-beta",
                "live-viewer",
            },
        )

        self.assertEqual(by_name["recorder-binance-spot"].publish, ("md.binance.>",))
        self.assertEqual(by_name["recorder-binance-spot"].subscribe_deny, (">",))
        self.assertEqual(by_name["recorder-binance-spot"].env_var, "MARKET_DATA_NATS_URL")

        self.assertEqual(by_name["recorder-databento-xnas"].publish, ("md.xnas.>",))

        self.assertEqual(
            by_name["strategy-alpha_1"].publish,
            ("strategy.alpha_1.status", "strategy.alpha_1.log"),
        )
        self.assertEqual(
            by_name["strategy-alpha_1"].subscribe,
            ("md.>", "strategy.alpha_1.control"),
        )
        self.assertTrue(by_name["strategy-alpha_1"].allow_responses)

        self.assertEqual(
            by_name["strategy-beta"].publish,
            ("custom.beta.status", "strategy.beta.log"),
        )
        self.assertEqual(
            by_name["strategy-beta"].subscribe,
            ("md.>", "custom.beta.control"),
        )

        # Custom strategy subjects must also be granted to live-viewer.
        self.assertEqual(
            by_name["live-viewer"].publish,
            ("strategy.*.control", "custom.beta.control"),
        )
        self.assertEqual(
            by_name["live-viewer"].subscribe,
            (
                "md.>",
                "strategy.*.status",
                "strategy.*.log",
                "_INBOX.live_viewer.>",
                "custom.beta.status",
            ),
        )

    def test_render_nats_server_conf_with_and_without_no_auth_user(self) -> None:
        config = _sample_config(viewer_enabled=True)
        users = nats_auth.users_for_deployment(config)
        fake_hash = "$2b$11$" + "a" * 53
        hashes = {u.user: fake_hash for u in users}

        rollout_conf = nats_auth.render_nats_server_conf(
            users, hashes, include_no_auth_user=True
        )
        self.assertIn('no_auth_user: "rollout-no-auth"', rollout_conf)
        self.assertIn('user: "rollout-no-auth"', rollout_conf)
        self.assertIn('publish: ["md.binance.>"]', rollout_conf)
        self.assertIn('subscribe: { deny: ">" }', rollout_conf)

        enforced_conf = nats_auth.render_nats_server_conf(
            users, hashes, include_no_auth_user=False
        )
        self.assertNotIn("no_auth_user", enforced_conf)
        self.assertNotIn("rollout-no-auth", enforced_conf)

    def test_render_nats_server_conf_rejects_plaintext_password(self) -> None:
        config = _sample_config(viewer_enabled=False)
        users = nats_auth.users_for_deployment(config)
        with self.assertRaises(ValueError):
            nats_auth.render_nats_server_conf(
                users, {u.user: "not-a-bcrypt-hash" for u in users}
            )

    def test_env_file_round_trip_percent_encodes_reserved_chars(self) -> None:
        spec = nats_auth.NatsUserSpec(
            user="live-viewer",
            unit="monte-live-viewer.service",
            env_var="NATS_URL",
            publish=("strategy.*.control",),
            subscribe=("md.>",),
        )
        secret = "p@ss:w/rd?#% 123456"
        rendered = nats_auth.render_unit_env_file(spec, secret)
        self.assertIn("NATS_URL=nats://live-viewer:p%40ss%3Aw%2Frd%3F%23%25%20123456@127.0.0.1:4222", rendered)
        recovered = nats_auth.parse_env_file_password(rendered, "NATS_URL", "live-viewer")
        self.assertEqual(recovered, secret)
        self.assertIsNone(
            nats_auth.parse_env_file_password(rendered, "NATS_URL", "other-user")
        )

    def test_dropin_and_env_paths(self) -> None:
        self.assertEqual(
            nats_auth.unit_env_path("monte-live-viewer.service"),
            "/etc/monte/nats-monte-live-viewer.env",
        )
        self.assertEqual(
            nats_auth.unit_dropin_path("monte-live-viewer.service"),
            "/etc/systemd/system/monte-live-viewer.service.d/nats.conf",
        )
        self.assertEqual(
            nats_auth.render_unit_dropin("monte-live-viewer.service"),
            "[Service]\nEnvironmentFile=/etc/monte/nats-monte-live-viewer.env\n",
        )

    def test_discover_strategy_units_parses_multiline_execstart_and_warns_cli_nats_url(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            runtime_json = Path(tmp) / "runtime.json"
            runtime_json.write_text(
                json.dumps({"strategy_id": "demo-mm-1"}), encoding="utf-8"
            )
            unit = Path(tmp) / "monte-strategy-demo.service"
            unit.write_text(
                "[Service]\n"
                "ExecStart=/srv/monte/target/release/monte_bot \\\n"
                f"  --config {runtime_json} \\\n"
                "  --prod-strategy-id 42 \\\n"
                "  --strategy-status-subject=custom.demo.status \\\n"
                "  --strategy-control-subject custom.demo.control \\\n"
                "  --live --nats-addr 127.0.0.1:4222\n",
                encoding="utf-8",
            )
            discovered = nats_auth.discover_strategy_units(tmp)
            self.assertEqual(len(discovered), 1)
            spec = discovered[0]
            self.assertEqual(spec.unit_name, "monte-strategy-demo.service")
            self.assertEqual(spec.strategy_id, "demo-mm-1")
            self.assertEqual(spec.status_subject, "custom.demo.status")
            self.assertEqual(spec.control_subject, "custom.demo.control")
            self.assertTrue(spec.has_cli_nats_url)

    def test_live_sim_units_get_the_subjects_their_bot_uses(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "runtime.json"
            config.write_text('{"strategy_id": "demo"}', encoding="utf-8")
            live, paper = "monte-strategy-live.service", "monte-strategy-paper.service"
            for unit, mode in ((live, "--live"), (paper, "--live-sim")):
                (Path(tmp) / unit).write_text(
                    f"[Service]\nExecStart=/bin/monte_bot --config {config} {mode}\n",
                    encoding="utf-8",
                )

            specs = nats_auth.discover_strategy_units(tmp)
            self.assertEqual([spec.strategy_id for spec in specs], ["demo", "demo_sim"])
            users = nats_auth.users_for_deployment(_sample_config(), specs)
            user = next(user for user in users if user.unit == paper)
            self.assertIn("strategy.demo_sim.status", user.publish)

            self.assertEqual(
                nats_auth.discover_strategy_units(tmp, strategy_ids={paper: "demo_sim"}), specs
            )
            with self.assertRaisesRegex(ValueError, f"{paper}: .*'demo'.*'demo_sim'"):
                nats_auth.discover_strategy_units(tmp, strategy_ids={paper: "demo"})

    def test_collect_strategies_discovers_by_default_and_explicit_entries_win(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "alpha.json").write_text('{"strategy_id": "alpha"}', encoding="utf-8")
            alpha, broken = "monte-strategy-alpha.service", "monte-strategy-broken.service"
            (root / alpha).write_text(
                f"[Service]\nExecStart=/bin/monte_bot --config {root}/alpha.json\n",
                encoding="utf-8",
            )

            def collect(*flags: str) -> dict[str, nats_auth.StrategyAuthSpec]:
                args = nats_auth_rollout.build_parser().parse_args(
                    ["enforce", "--services-config", "unused", "--systemd-dir", tmp, *flags]
                )
                strategies = nats_auth_rollout._collect_strategies(args)
                nats_auth.users_for_deployment(_sample_config(), strategies)
                return {spec.unit_name: spec for spec in strategies}

            self.assertEqual(collect()[alpha].strategy_id, "alpha")
            self.assertEqual(collect("--no-discover-strategies"), {})
            # The bot uses its config's ID, so a different one can't be right.
            self.assertEqual(set(collect("--strategy", f"{alpha}:alpha")), {alpha})
            with self.assertRaisesRegex(ValueError, f"{alpha}: .*'renamed'.*'alpha'"):
                collect("--strategy", f"{alpha}:renamed")
            self.assertEqual(
                set(collect("--strategy", "other.service:other")), {alpha, "other.service"}
            )
            with self.assertRaisesRegex(ValueError, f"duplicate systemd unit '{alpha}'"):
                collect("--strategy", f"{alpha}:alpha", "--strategy", f"{alpha}:alpha")

            # An unreadable ID can be supplied, and the unit's other settings are kept.
            (root / broken).write_text(
                "[Service]\nExecStart=/bin/monte_bot --config /missing.json "
                "--strategy-status-subject custom.status --nats-url nats://127.0.0.1:4222\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, f"pass --strategy {broken}"):
                collect()
            specs = collect("--strategy", f"{broken}:fixed")
            self.assertEqual(set(specs), {alpha, broken})
            self.assertEqual(specs[broken].strategy_id, "fixed")
            self.assertEqual(specs[broken].status_subject, "custom.status")
            self.assertTrue(specs[broken].has_cli_nats_url)

            overrides = root / "strategies.json"
            overrides.write_text(
                json.dumps(
                    [{"unit_name": broken, "strategy_id": "x", "status_subject": "json.status"}]
                ),
                encoding="utf-8",
            )
            specs = collect("--strategies-json", str(overrides))
            self.assertEqual(specs[broken].status_subject, "json.status")

            with (
                patch.object(
                    nats_auth_rollout.DeploymentConfig, "from_file", return_value=_sample_config()
                ),
                redirect_stderr(io.StringIO()) as stderr,
            ):
                code = nats_auth_rollout.main(
                    ["prepare", "--services-config", "unused", "--systemd-dir", tmp]
                )
            self.assertEqual(code, 1)
            self.assertIn(f"error: {broken}", stderr.getvalue())

    def test_unusable_strategy_units_are_named_without_a_traceback(self) -> None:
        first, second = "monte-strategy-a.service", "monte-strategy-b.service"

        def same_id(root: Path) -> None:
            (root / "same.json").write_text('{"strategy_id": "same"}', encoding="utf-8")
            for unit in (first, second):
                (root / unit).write_text(
                    f"[Service]\nExecStart=/bin/monte_bot --config {root}/same.json\n",
                    encoding="utf-8",
                )

        def dangling_symlink(root: Path) -> None:
            (root / first).symlink_to(root / "missing")

        def unbalanced_quote(root: Path) -> None:
            (root / first).write_text("[Service]\nExecStart=/bin/x 'oops\n", encoding="utf-8")

        for setup, units in (
            (same_id, (first, second)),
            (dangling_symlink, (first,)),
            (unbalanced_quote, (first,)),
        ):
            for command in ("prepare", "enforce"):
                with (
                    self.subTest(setup=setup.__name__, command=command),
                    tempfile.TemporaryDirectory() as tmp,
                    patch.object(
                        nats_auth_rollout.DeploymentConfig,
                        "from_file",
                        return_value=_sample_config(),
                    ),
                    redirect_stderr(io.StringIO()) as stderr,
                ):
                    setup(Path(tmp))
                    code = nats_auth_rollout.main(
                        [command, "--services-config", "unused", "--systemd-dir", tmp]
                    )
                    self.assertEqual(code, 1)
                    self.assertTrue(stderr.getvalue().startswith("error: "))
                    for unit in units:
                        self.assertIn(unit, stderr.getvalue())

    def test_prepare_rotates_only_the_requested_group(self) -> None:
        # The second unit's name doesn't mark it as a strategy.
        strategies = [
            nats_auth.StrategyAuthSpec(strategy_id="a", unit_name="monte-strategy-a.service"),
            nats_auth.StrategyAuthSpec(strategy_id="b", unit_name="other.service"),
        ]
        strategy_users = {"strategy-a", "strategy-b"}
        other_users = {
            "recorder-binance-spot", "recorder-databento-xnas", "live-viewer", "dev-readonly"
        }
        ran: list[list[str]] = []

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            ran.append(command)
            return subprocess.CompletedProcess(command, 0)

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(nats_auth_rollout, "validate_nats_conf"),
            patch.object(nats_auth_rollout, "hash_password", return_value="$2b$" + "x" * 56),
            patch.object(nats_auth_rollout.subprocess, "run", side_effect=fake_run),
            patch.object(nats_auth_rollout.os, "geteuid", return_value=1000),
        ):
            def prepare(**kwargs: bool) -> tuple[dict[str, str], list[str]]:
                summary = nats_auth_rollout.prepare_rollout(
                    _sample_config(),
                    strategies=strategies,
                    env_dir=f"{tmp}/env",
                    systemd_dir=f"{tmp}/systemd",
                    include_dev_readonly=True,
                    execute=True,
                    **kwargs,
                )
                contents = {
                    u["user"]: Path(u["env_file"]).read_text(encoding="utf-8")
                    for u in summary["users"]
                }
                return contents, summary["rotate_users"]

            before, _ = prepare()
            self.assertEqual(set(before), strategy_users | other_users)
            for kwargs, expected in (
                ({}, set()),
                ({"rotate_non_strategies": True}, other_users),
                ({"rotate_strategies": True}, strategy_users),
                (
                    {"rotate_non_strategies": True, "rotate_strategies": True},
                    strategy_users | other_users,
                ),
            ):
                with self.subTest(**kwargs):
                    after, reported = prepare(**kwargs)
                    self.assertEqual({u for u in after if after[u] != before[u]}, expected)
                    self.assertEqual(set(reported), expected)
                    before = after

            ran.clear()
            prepare(restart_non_strategies=True)
            restarted = {command[2] for command in ran if command[1] == "restart"}
            self.assertEqual(len(restarted), 3)
            self.assertTrue(restarted.isdisjoint({s.unit_name for s in strategies}))

    def test_prepare_passes_each_rotate_flag_and_rejects_the_old_one(self) -> None:
        argv = ["prepare", "--services-config", "unused", "--no-discover-strategies"]
        for flag in ("--rotate-non-strategies", "--rotate-strategies"):
            with (
                self.subTest(flag=flag),
                patch.object(nats_auth_rollout.DeploymentConfig, "from_file"),
                patch.object(nats_auth_rollout, "prepare_rollout", return_value={}) as prepare,
                patch("builtins.print"),
            ):
                self.assertEqual(nats_auth_rollout.main([*argv, flag]), 0)
                for name in ("rotate_non_strategies", "rotate_strategies"):
                    self.assertEqual(
                        prepare.call_args.kwargs[name], f"--{name}".replace("_", "-") == flag
                    )
        with redirect_stderr(io.StringIO()) as stderr, self.assertRaises(SystemExit):
            nats_auth_rollout.main([*argv, "--rotate"])
        self.assertIn("--rotate-strategies", stderr.getvalue())

    def test_discover_strategy_units_refuses_unit_without_readable_strategy_id(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            unit = Path(tmp) / "monte-strategy-missing.service"
            unit.write_text(
                "[Service]\n"
                "ExecStart=/srv/monte/target/release/monte_bot --prod-strategy-id 99 --live\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                nats_auth.discover_strategy_units(tmp)

    def test_check_connz_auth(self) -> None:
        payload = {
            "connections": [
                {"cid": 1, "name": "monte-binance-market-data-writer", "authorized_user": "recorder-binance-spot"},
                {"cid": 2, "name": "monte-live-viewer", "authorized_user": "rollout-no-auth"},
                {"cid": 3, "name": "anonymous-probe"},
            ]
        }
        report = nats_auth.check_connz_auth(payload)
        self.assertFalse(report.ok)
        self.assertEqual(len(report.authenticated), 1)
        self.assertEqual(len(report.unauthenticated), 2)

        all_auth = {
            "connections": [
                {"cid": 1, "name": "monte-binance-market-data-writer", "authorized_user": "recorder-binance-spot"},
                {"cid": 2, "name": "monte-live-viewer", "authorized_user": "live-viewer"},
            ]
        }
        ok_report = nats_auth.check_connz_auth(all_auth)
        self.assertTrue(ok_report.ok)
        self.assertEqual(len(ok_report.authenticated), 2)

    def test_enforce_refuses_to_disconnect_a_user_missing_from_the_new_config(self) -> None:
        config = _sample_config()
        strategy = nats_auth.StrategyAuthSpec(
            strategy_id="alpha", unit_name="monte-strategy-alpha.service"
        )
        connz = {
            "connections": [
                {"cid": cid, "name": spec.user, "authorized_user": spec.user}
                for cid, spec in enumerate(nats_auth.users_for_deployment(config, [strategy]))
            ]
        }
        with patch.object(nats_auth_rollout, "fetch_connz", return_value=connz):
            with self.assertRaisesRegex(RuntimeError, "strategy-alpha is not in the new config"):
                nats_auth_rollout.enforce_rollout(config)
            for kwargs in ({"strategies": [strategy]}, {"force": True}):
                with redirect_stderr(io.StringIO()):
                    summary = nats_auth_rollout.enforce_rollout(config, **kwargs)
                self.assertTrue(summary["connz"]["ok"])
                self.assertEqual(
                    [c["authorized_user"] for c in summary["would_disconnect"]],
                    ["strategy-alpha"] if "force" in kwargs else [],
                )

    def test_enforce_reports_every_client_it_would_disconnect(self) -> None:
        users = [None, "strategy-alpha", "dev-readonly", "recorder-old", "live-viewer"]
        connz = {
            "connections": [
                {"cid": cid, "name": user or "stray", "authorized_user": user}
                for cid, user in enumerate(users)
            ]
        }
        expected = (
            r"(?s)1 connection\(s\) unauthenticated .*\(stray\): restart"
            r".*dev-readonly .*--include-dev-readonly"
            r".*recorder-old .*--services-config"
            r".*strategy-alpha .*--discover-strategies"
        )
        with patch.object(nats_auth_rollout, "fetch_connz", return_value=connz):
            with self.assertRaisesRegex(RuntimeError, expected) as caught:
                nats_auth_rollout.enforce_rollout(_sample_config())
            self.assertNotIn("live-viewer", str(caught.exception))
            with redirect_stderr(io.StringIO()) as stderr:
                summary = nats_auth_rollout.enforce_rollout(_sample_config(), force=True)
        self.assertRegex(stderr.getvalue(), expected)
        self.assertEqual(
            [c["authorized_user"] for c in summary["would_disconnect"]], users[:-1]
        )


class TestNatsAuthLiveServerRollout(unittest.TestCase):
    """End-to-end verification of the 4-step zero-downtime rollout against a real nats-server."""

    def setUp(self) -> None:
        if shutil.which("nats-server") is None:
            self.skipTest("nats-server not installed")
        try:
            nats_auth.hash_password("probe-password-1234", cost=4)
        except RuntimeError:
            self.skipTest("no bcrypt implementation available")

    def test_bootstrap_nats_server_conf_is_deny_by_default(self) -> None:
        from monte.deployment.nats_server import NATS_SERVER_CONF

        nats_port = _free_port()
        http_port = _free_port()
        conf_text = NATS_SERVER_CONF.replace("port: 4222", f"port: {nats_port}").replace(
            "http: 127.0.0.1:8222", f"http: 127.0.0.1:{http_port}"
        )
        nats_auth.validate_nats_conf(conf_text)
        with tempfile.TemporaryDirectory() as tmp:
            conf_path = Path(tmp) / "nats-server.conf"
            conf_path.write_text(conf_text, encoding="utf-8")
            proc = subprocess.Popen(
                ["nats-server", "-c", str(conf_path)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                _wait_for_port(nats_port)
                rejected, reply = nats_auth.probe_unauthenticated_rejected(
                    "127.0.0.1", nats_port
                )
                self.assertTrue(rejected, reply)
                self.assertIn("Authorization Violation", reply)
            finally:
                proc.terminate()
                proc.wait(timeout=3)

    def test_zero_downtime_four_step_rollout_and_permissions(self) -> None:
        nats_port = _free_port()
        http_port = _free_port()
        config = _sample_config(viewer_enabled=True)
        strategies = [
            nats_auth.StrategyAuthSpec(
                strategy_id="alpha",
                unit_name="monte-strategy-alpha.service",
            )
        ]
        users = nats_auth.users_for_deployment(
            config, strategies, include_dev_readonly=True
        )
        passwords = {u.user: nats_auth.generate_password() for u in users}
        hashes = {user: nats_auth.hash_password(pw, cost=4) for user, pw in passwords.items()}

        with tempfile.TemporaryDirectory() as tmp:
            conf_path = Path(tmp) / "nats-server.conf"
            conf_path.write_text(
                f"host: 127.0.0.1\nport: {nats_port}\nmax_payload: 8MB\nhttp: 127.0.0.1:{http_port}\n",
                encoding="utf-8",
            )
            proc = subprocess.Popen(
                ["nats-server", "-c", str(conf_path)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            sockets: list[socket.socket] = []
            try:
                _wait_for_port(nats_port)
                _wait_for_port(http_port)

                # Legacy unauthenticated client connects before rollout.
                legacy_sock, legacy_reader = _nats_connect(nats_port, name="legacy-unauth")
                sockets.append(legacy_sock)

                # Step 1: Clients connect with per-unit credentials while server is still open.
                # nats-server accepts CONNECT credentials and records authorized_user in /connz?auth=1.
                rec_sock, rec_reader = _nats_connect(
                    nats_port,
                    name="monte-binance-market-data-writer",
                    user="recorder-binance-spot",
                    password=passwords["recorder-binance-spot"],
                )
                sockets.append(rec_sock)

                strat_sock, strat_reader = _nats_connect(
                    nats_port,
                    name="monte-live-bot",
                    user="strategy-alpha",
                    password=passwords["strategy-alpha"],
                )
                sockets.append(strat_sock)

                viewer_sock, viewer_reader = _nats_connect(
                    nats_port,
                    name="monte-live-viewer",
                    user="live-viewer",
                    password=passwords["live-viewer"],
                )
                sockets.append(viewer_sock)

                # Step 2: While legacy client is connected, /connz?auth=1 must flag it.
                connz_before = nats_auth.fetch_connz(f"127.0.0.1:{http_port}")
                report_before = nats_auth.check_connz_auth(connz_before)
                self.assertFalse(report_before.ok)
                self.assertEqual(len(report_before.unauthenticated), 1)
                self.assertEqual(report_before.unauthenticated[0].name, "legacy-unauth")

                # Disconnect legacy client and re-verify.
                legacy_reader.close()
                legacy_sock.close()
                time.sleep(0.15)
                connz_after = nats_auth.fetch_connz(f"127.0.0.1:{http_port}")
                report_after = nats_auth.check_connz_auth(connz_after)
                self.assertTrue(report_after.ok, report_after.to_dict())
                self.assertEqual(
                    {c.authorized_user for c in report_after.authenticated},
                    {"recorder-binance-spot", "strategy-alpha", "live-viewer"},
                )

                # Step 3: Enable authorization via SIGHUP (zero downtime for credentialed clients).
                enforced_conf = nats_auth.render_nats_server_conf(
                    users,
                    hashes,
                    port=nats_port,
                    http=f"127.0.0.1:{http_port}",
                    include_no_auth_user=False,
                )
                nats_auth.validate_nats_conf(enforced_conf)
                conf_path.write_text(enforced_conf, encoding="utf-8")
                proc.send_signal(signal.SIGHUP)
                time.sleep(0.2)

                # Unauthenticated local process must now be rejected.
                rejected, reply = nats_auth.probe_unauthenticated_rejected(
                    "127.0.0.1", nats_port
                )
                self.assertTrue(rejected, reply)
                self.assertIn("Authorization Violation", reply)

                # Existing authenticated clients stayed connected without downtime and have
                # their per-user permissions enforced immediately.
                rec_sock.sendall(b"PUB md.okx.btcusdt.default 2\r\nhi\r\nPING\r\n")
                err_line = rec_reader.readline().decode("utf-8").strip()
                self.assertIn("Permissions Violation", err_line)
                self.assertEqual(rec_reader.readline().decode("utf-8").strip(), "PONG")

                rec_sock.sendall(b"SUB md.> 1\r\nPING\r\n")
                sub_err = rec_reader.readline().decode("utf-8").strip()
                self.assertIn("Permissions Violation", sub_err)
                self.assertEqual(rec_reader.readline().decode("utf-8").strip(), "PONG")

                # Verify LiveViewer -> Strategy control request-reply works (allow_responses).
                strat_sock.sendall(b"SUB strategy.alpha.control 1\r\nPING\r\n")
                self.assertEqual(strat_reader.readline().decode("utf-8").strip(), "PONG")

                viewer_sock.sendall(b"SUB _INBOX.live_viewer.1 1\r\nPING\r\n")
                self.assertEqual(viewer_reader.readline().decode("utf-8").strip(), "PONG")

                viewer_sock.sendall(
                    b"PUB strategy.alpha.control _INBOX.live_viewer.1 4\r\nstop\r\n"
                )
                msg_hdr = strat_reader.readline().decode("utf-8").strip()
                self.assertEqual(msg_hdr, "MSG strategy.alpha.control 1 _INBOX.live_viewer.1 4")
                self.assertEqual(strat_reader.readline().decode("utf-8").strip(), "stop")

                strat_sock.sendall(b"PUB _INBOX.live_viewer.1 2\r\nok\r\n")
                reply_hdr = viewer_reader.readline().decode("utf-8").strip()
                self.assertEqual(reply_hdr, "MSG _INBOX.live_viewer.1 1 2")
                self.assertEqual(viewer_reader.readline().decode("utf-8").strip(), "ok")

                # Verify dev-readonly can subscribe to market data & status, but cannot publish
                # or subscribe to control subjects.
                dev_sock, dev_reader = _nats_connect(
                    nats_port,
                    name="dev-tunnel-viewer",
                    user="dev-readonly",
                    password=passwords["dev-readonly"],
                )
                sockets.append(dev_sock)
                dev_sock.sendall(b"SUB md.binance.> 1\r\nPING\r\n")
                self.assertEqual(dev_reader.readline().decode("utf-8").strip(), "PONG")
                dev_sock.sendall(b"PUB strategy.alpha.control 4\r\nstop\r\nPING\r\n")
                self.assertIn("Permissions Violation", dev_reader.readline().decode("utf-8"))
                self.assertEqual(dev_reader.readline().decode("utf-8").strip(), "PONG")
                dev_sock.sendall(b"SUB strategy.alpha.control 2\r\nPING\r\n")
                self.assertIn("Permissions Violation", dev_reader.readline().decode("utf-8"))
                self.assertEqual(dev_reader.readline().decode("utf-8").strip(), "PONG")

                # Verify Recorder -> Strategy & dev-readonly market data flow works.
                strat_sock.sendall(b"SUB md.binance.> 2\r\nPING\r\n")
                self.assertEqual(strat_reader.readline().decode("utf-8").strip(), "PONG")
                rec_sock.sendall(b"PUB md.binance.btcusdt.default 4\r\ntick\r\n")
                md_hdr = strat_reader.readline().decode("utf-8").strip()
                self.assertEqual(md_hdr, "MSG md.binance.btcusdt.default 2 4")
                self.assertEqual(strat_reader.readline().decode("utf-8").strip(), "tick")
                dev_hdr = dev_reader.readline().decode("utf-8").strip()
                self.assertEqual(dev_hdr, "MSG md.binance.btcusdt.default 1 4")
                self.assertEqual(dev_reader.readline().decode("utf-8").strip(), "tick")
            finally:
                for sock in sockets:
                    try:
                        sock.close()
                    except OSError:
                        pass
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
                if proc.stderr:
                    proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
