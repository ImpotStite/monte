from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest import mock

from monte.signal_sampling.historical_dispatch import (
    DispatchConfig,
    DispatchPlan,
    DispatchShard,
    HistoricalServer,
    PartitionKey,
    build_signal_sampling_plan,
    command_uses_cargo_run,
    execute_plan,
    main,
    parse_timestamp_ns,
)


class HistoricalDispatchTests(unittest.TestCase):
    def test_parse_timestamp_preserves_nanosecond_fraction(self) -> None:
        self.assertEqual(
            parse_timestamp_ns("1970-01-01T00:00:00.123456789Z"),
            123_456_789,
        )

    def test_signal_sampling_plan_splits_by_day_and_prefers_cached_servers(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-01")
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-02")
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-03")
            config = DispatchConfig.from_dict(
                {
                    "colo": "fal",
                    "catalog_root": str(root),
                    "servers": [
                        {
                            "name": "historical-1",
                            "host": "hist1.example.com",
                            "repo_path": "/srv/monte",
                            "market_data_root": "/data/market_data",
                            "output_root": "/data/outputs",
                            "cached_partitions": [
                                "KURU1.MONUSDC/default/2026-06-01",
                            ],
                        },
                        {
                            "name": "historical-2",
                            "host": "hist2.example.com",
                            "repo_path": "/srv/monte",
                            "market_data_root": "/data/market_data",
                            "cached_partitions": [
                                "KURU1.MONUSDC/default/2026-06-02",
                            ],
                        },
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "init_ts": "2026-06-01T11:00:00Z",
                "start_ts": "2026-06-01T12:00:00Z",
                "end_ts": "2026-06-03T00:30:00Z",
            }

            plan = build_signal_sampling_plan(
                config=config,
                spec=spec,
                init_lookback_seconds=3600,
                job_id="job-a",
            )

            self.assertEqual(len(plan.shards), 3)
            self.assertEqual(
                [shard.partition.date for shard in plan.shards],
                ["2026-06-01", "2026-06-02", "2026-06-03"],
            )
            self.assertEqual(
                [shard.server.name for shard in plan.shards],
                ["historical-1", "historical-2", "historical-1"],
            )
            self.assertEqual(
                [shard.cached_on_server for shard in plan.shards],
                [True, True, False],
            )
            self.assertEqual(
                plan.shards[0].stdin_spec["init_ts"],
                parse_timestamp_ns("2026-06-01T11:00:00Z"),
            )
            self.assertEqual(
                plan.shards[1].stdin_spec["init_ts"],
                parse_timestamp_ns("2026-06-01T23:00:00Z"),
            )
            import shlex

            self.assertEqual(plan.shards[0].argv[0], "ssh")
            wrapped = shlex.split(plan.shards[0].argv[-1])
            self.assertEqual(wrapped[:6], ["sudo", "-u", "monte", "-H", "sh", "-c"])
            self.assertEqual(len(wrapped), 7)
            self.assertIn('export PATH="$HOME/.cargo/bin:$PATH"', wrapped[6])
            self.assertIn("--market-data-root /data/market_data/fal", wrapped[6])
            self.assertIn(
                "--output-path /data/outputs/job-a/KURU1.MONUSDC.default.2026-06-01",
                wrapped[6],
            )

    def test_a_job_over_several_days_refuses_an_end_sampler(self) -> None:
        self.assertEqual(len(self._plan([{"type": "EndSampler"}], days=1).shards), 1)
        with self.assertRaisesRegex(ValueError, "does not support EndSampler"):
            self._plan([{"type": "EndSampler"}], days=2)

    def _plan(self, samplers: list[dict], days: int):
        return build_signal_sampling_plan(
            config=DispatchConfig.from_dict(
                {"colo": "fal", "servers": [{"name": "s1", "market_data_root": "/data/market_data"}]}
            ),
            spec={
                "samplers": samplers,
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "start_ts": "2026-06-01T00:00:00Z",
                "end_ts": f"2026-06-{days + 1:02d}T00:00:00Z",
            },
            allow_missing_manifests=True,
        )

    def test_different_jobs_of_one_window_write_different_files(self) -> None:
        def output_path(lookback_seconds: int = 0, colo: str = "fal", **changes) -> str:
            config = DispatchConfig.from_dict(
                {"colo": colo, "servers": [{"name": "s1", "market_data_root": "/data/market_data"}]}
            )
            plan = build_signal_sampling_plan(
                config=config,
                spec={
                    "samplers": [],
                    "signals": [],
                    "output_signals": [],
                    "feeds": [{"instrument": "KURU1.MONUSDC"}],
                    "start_ts": "2026-06-01T12:00:00Z",
                    "end_ts": "2026-06-01T13:00:00Z",
                    **changes,
                },
                init_lookback_seconds=lookback_seconds,
                allow_missing_manifests=True,
            )
            return plan.shards[0].output_path

        midpoint = {"id": "Midpoint:mid", "type": "Midpoint", "instrument": "KURU1.MONUSDC"}
        paths = [
            output_path(),
            output_path(signals=[midpoint]),
            output_path(samplers=[{"type": "TimeSampler", "interval_seconds": 1}]),
            output_path(lookback_seconds=60),
            output_path(colo="nrt"),
        ]
        self.assertEqual(len(set(paths)), len(paths), paths)
        self.assertEqual(output_path(), paths[0])

    def test_dispatch_config_reads_and_validates_server_service_user(self) -> None:
        config = DispatchConfig.from_dict(
            {
                "colo": "fal",
                "servers": [
                    {
                        "name": "s1",
                        "host": "hist.example",
                        "service_user": "trading",
                        "market_data_root": "/data/market_data",
                    }
                ],
            }
        )
        self.assertEqual(config.servers[0].service_user, "trading")

        for bad_user in ("root", "", "#0"):
            with self.subTest(bad_user=bad_user):
                with self.assertRaises(ValueError):
                    DispatchConfig.from_dict(
                        {
                            "colo": "fal",
                            "servers": [
                                {
                                    "name": "s1",
                                    "host": "hist.example",
                                    "service_user": bad_user,
                                    "market_data_root": "/data/market_data",
                                }
                            ],
                        }
                    )

    def test_cached_partitions_keep_a_dotted_symbol_under_its_venue(self) -> None:
        from monte.signal_sampling.historical_dispatch import _partition_from_value

        for instrument in ("XYZ.ANTUSDCP", "HYPERLIQUID.XYZ.ANTUSDCP"):
            key = _partition_from_value(
                {"exchange": "HYPERLIQUID", "instrument": instrument, "date": "2026-11-20"}
            )
            self.assertEqual((key.exchange, key.instrument), ("HYPERLIQUID", "XYZ.ANTUSDCP"))
        key = _partition_from_value("HYPERLIQUID.XYZ.ANTUSDCP/2026-11-20")
        self.assertEqual((key.exchange, key.instrument), ("HYPERLIQUID", "XYZ.ANTUSDCP"))

    def test_cached_partitions_keep_a_renamed_venue_under_its_persisted_name(self) -> None:
        from monte.signal_sampling.historical_dispatch import _partition_from_value

        for value in (
            "KURU1.MONUSDC/2026-06-01",
            {"exchange": "KURU1", "instrument": "MONUSDC", "date": "2026-06-01"},
            {"exchange": "KURU1", "instrument": "KURU1.MONUSDC", "date": "2026-06-01"},
        ):
            key = _partition_from_value(value)
            self.assertEqual((key.exchange, key.instrument), ("KURU", "MONUSDC"), value)

    def test_missing_manifest_fails_unless_allowed(self) -> None:
        with TemporaryDirectory() as tmp:
            config = DispatchConfig.from_dict(
                {
                    "colo": "fal",
                    "catalog_root": tmp,
                    "servers": [
                        {
                            "name": "historical-1",
                            "market_data_root": "/data/market_data",
                        }
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "start_ts": "2026-06-01T00:00:00Z",
                "end_ts": "2026-06-01T00:01:00Z",
            }

            with self.assertRaises(FileNotFoundError):
                build_signal_sampling_plan(config=config, spec=spec)

            plan = build_signal_sampling_plan(
                config=config,
                spec=spec,
                allow_missing_manifests=True,
            )
            self.assertEqual(len(plan.shards), 1)

    def test_legacy_key_value_manifest_layout_is_still_accepted(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = (
                root
                / "fal"
                / "exchange=KURU"
                / "instrument=MONUSDC"
                / "channel=default"
                / "date=2026-06-01"
            )
            path.mkdir(parents=True)
            (path / "manifest.json").write_text("{}", encoding="utf-8")
            config = DispatchConfig.from_dict(
                {
                    "colo": "fal",
                    "catalog_root": str(root),
                    "servers": [
                        {
                            "name": "historical-1",
                            "market_data_root": "/data/market_data",
                        }
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "start_ts": "2026-06-01T00:00:00Z",
                "end_ts": "2026-06-01T00:01:00Z",
            }

            plan = build_signal_sampling_plan(config=config, spec=spec)

            self.assertEqual(len(plan.shards), 1)

    def test_cli_signal_sampling_dry_run_outputs_json_plan(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "COINBASE", "MONUSD", "default", "2026-06-03")
            config_path = root / "dispatch.json"
            spec_path = root / "spec.json"
            config_path.write_text(
                json.dumps(
                    {
                        "colo": "fal",
                        "catalog_root": str(root),
                        "servers": [
                            {
                                "name": "local-historical",
                                "repo_path": "/srv/monte",
                                "market_data_root": "/data/market_data",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            spec_path.write_text(
                json.dumps(
                    {
                        "samplers": [],
                        "signals": [],
                        "output_signals": [],
                        "feeds": [{"instrument": "COINBASE.MONUSD"}],
                        "start_ts": "2026-06-03T09:49:48Z",
                        "end_ts": "2026-06-03T09:49:54Z",
                    }
                ),
                encoding="utf-8",
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "signal-sampling",
                        "--config",
                        str(config_path),
                        "--spec",
                        str(spec_path),
                        "--job-id",
                        "coinbase-test",
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["kind"], "signal_sampling")
            self.assertEqual(payload["job_id"], "coinbase-test")
            self.assertEqual(payload["shards"][0]["server"], "local-historical")
            self.assertEqual(payload["shards"][0]["partition"]["exchange"], "COINBASE")
            self.assertEqual(payload["shards"][0]["partition"]["instrument"], "MONUSD")

    def test_execute_plan_parallel_runs_concurrently_and_preserves_shard_order(
        self,
    ) -> None:
        server = HistoricalServer(name="s1", host="fal1", repo_path="/srv/monte")
        shards = tuple(
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", f"2026-06-0{i + 1}"),
                server=server,
                cached_on_server=True,
                start_ns=i * 1000,
                end_ns=(i + 1) * 1000,
                init_ns=0,
                output_path=f"/tmp/out_{i}.csv",
                argv=("target/release/signal_sampling", str(i)),
                stdin_spec={"shard": i},
            )
            for i in range(4)
        )
        plan = DispatchPlan(kind="signal_sampling", job_id="job", shards=shards)

        for bad_workers in (0, -1, True, False, 2.5):
            with self.subTest(bad_workers=bad_workers):
                with self.assertRaises(ValueError):
                    execute_plan(plan, max_workers=bad_workers)  # type: ignore[arg-type]

        barrier = threading.Barrier(3, timeout=5.0)
        barrier_hit = threading.Event()
        active = 0
        max_active = 0
        lock = threading.Lock()

        def fake_run(argv, **kwargs):
            nonlocal active, max_active
            idx = int(argv[1])
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                if idx < 3:
                    barrier.wait()
                    barrier_hit.set()
                return subprocess.CompletedProcess(
                    args=argv, returncode=0, stdout=f"shard-{idx}", stderr=""
                )
            finally:
                with lock:
                    active -= 1

        with mock.patch("monte.signal_sampling.historical_dispatch.subprocess.run", side_effect=fake_run):
            results = execute_plan(plan, max_workers=3)

        self.assertTrue(barrier_hit.is_set())
        self.assertEqual(max_active, 3)
        self.assertEqual([r.stdout for r in results], ["shard-0", "shard-1", "shard-2", "shard-3"])

    def test_execute_plan_parallel_cancels_queued_shards_on_error(self) -> None:
        server = HistoricalServer(name="s1", host="fal1", repo_path="/srv/monte")
        shards = tuple(
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", f"2026-06-0{i + 1}"),
                server=server,
                cached_on_server=True,
                start_ns=i * 1000,
                end_ns=(i + 1) * 1000,
                init_ns=0,
                output_path=f"/tmp/out_{i}.csv",
                argv=("target/release/signal_sampling", str(i)),
                stdin_spec={"shard": i},
            )
            for i in range(6)
        )
        plan = DispatchPlan(kind="signal_sampling", job_id="job", shards=shards)

        started: list[int] = []
        lock = threading.Lock()
        shard0_gate = threading.Event()
        shard1_failed = threading.Event()

        def fake_run(argv, **kwargs):
            idx = int(argv[1])
            with lock:
                started.append(idx)
            if idx == 1:
                shard1_failed.set()
                raise subprocess.CalledProcessError(1, argv)
            if idx == 0:
                shard1_failed.wait(timeout=5.0)
            shard0_gate.wait(timeout=0.05)
            return subprocess.CompletedProcess(args=argv, returncode=0, stdout="", stderr="")

        with mock.patch("monte.signal_sampling.historical_dispatch.subprocess.run", side_effect=fake_run):
            with self.assertRaises(subprocess.CalledProcessError):
                execute_plan(plan, max_workers=2)

        self.assertLess(len(started), len(shards))

    def test_execute_plan_cargo_run_guard_groups_by_host_and_repo(self) -> None:
        for cmd in (
            "cargo run --release --bin signal_sampling --",
            "/usr/bin/cargo run --release --bin signal_sampling --",
            "$HOME/.cargo/bin/cargo run --release --bin signal_sampling --",
            "cargo +nightly --offline run --release --bin signal_sampling --",
            "sudo -u monte -H sh -c 'cargo run --release --bin signal_sampling --'",
            "cargo build --release && target/release/signal_sampling",
        ):
            with self.subTest(cargo_cmd=cmd):
                self.assertTrue(command_uses_cargo_run(cmd))

        for cmd in (
            "target/release/signal_sampling --spec foo.json",
            "/srv/monte/target/release/signal_sampling",
            "mycargo run --spec foo.json",
        ):
            with self.subTest(prebuilt_cmd=cmd):
                self.assertFalse(command_uses_cargo_run(cmd))

        # Two different server names pointing to the same (host, repo_path) must be rejected.
        alias_a = HistoricalServer(name="fal1-a", host="fal1", repo_path="/srv/monte")
        alias_b = HistoricalServer(name="fal1-b", host="fal1", repo_path="/srv/monte")
        alias_shards = (
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", "2026-06-01"),
                server=alias_a,
                cached_on_server=True,
                start_ns=0,
                end_ns=1000,
                init_ns=0,
                output_path="/tmp/out_0.csv",
                argv=("ssh", "fal1", "sudo -u monte -H sh -c 'cargo run --release --'"),
                stdin_spec={"shard": 0},
            ),
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", "2026-06-02"),
                server=alias_b,
                cached_on_server=True,
                start_ns=1000,
                end_ns=2000,
                init_ns=0,
                output_path="/tmp/out_1.csv",
                argv=("ssh", "fal1", "sudo -u monte -H sh -c 'cargo run --release --'"),
                stdin_spec={"shard": 1},
            ),
        )
        with self.assertRaisesRegex(ValueError, "prebuilt signal_sampling binary"):
            execute_plan(
                DispatchPlan(kind="signal_sampling", job_id="job", shards=alias_shards),
                max_workers=2,
            )

        # Real build_signal_sampling_plan SSH/as_service_user argv on 1 host with 2 shards.
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "COINBASE", "MONUSD", "default", "2026-06-01")
            self._write_manifest(root, "COINBASE", "MONUSD", "default", "2026-06-02")
            config = DispatchConfig.from_dict(
                {
                    "colo": "fal",
                    "catalog_root": str(root),
                    "servers": [
                        {
                            "name": "fal1",
                            "host": "fal1.example",
                            "repo_path": "/srv/monte",
                            "market_data_root": "/data/market_data",
                        }
                    ],
                }
            )
            real_plan = build_signal_sampling_plan(
                config=config,
                spec={"signals": [], "samplers": [], "lookaheads": []},
                instrument="COINBASE.MONUSD",
                start="2026-06-01T00:00:00Z",
                end="2026-06-03T00:00:00Z",
            )
            with self.assertRaisesRegex(ValueError, "prebuilt signal_sampling binary"):
                execute_plan(real_plan, max_workers=2)

        # Distinct hosts with 1 shard each are allowed even with cargo run.
        host_a = HistoricalServer(name="fal1", host="fal1", repo_path="/srv/monte")
        host_b = HistoricalServer(name="fal2", host="fal2", repo_path="/srv/monte")
        distinct_shards = (
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", "2026-06-01"),
                server=host_a,
                cached_on_server=True,
                start_ns=0,
                end_ns=1000,
                init_ns=0,
                output_path="/tmp/out_0.csv",
                argv=("ssh", "fal1", "cargo run --release --"),
                stdin_spec={"shard": 0},
            ),
            DispatchShard(
                partition=PartitionKey("COINBASE", "MONUSD", "default", "2026-06-02"),
                server=host_b,
                cached_on_server=True,
                start_ns=1000,
                end_ns=2000,
                init_ns=0,
                output_path="/tmp/out_1.csv",
                argv=("ssh", "fal2", "cargo run --release --"),
                stdin_spec={"shard": 1},
            ),
        )
        with mock.patch(
            "monte.signal_sampling.historical_dispatch.subprocess.run",
            side_effect=lambda argv, **kw: subprocess.CompletedProcess(argv, 0, "ok", ""),
        ):
            results = execute_plan(
                DispatchPlan(kind="signal_sampling", job_id="job", shards=distinct_shards),
                max_workers=2,
            )
        self.assertEqual(len(results), 2)

    def test_cli_max_workers_validation_and_execute_wiring(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "COINBASE", "MONUSD", "default", "2026-06-01")
            config_path = root / "dispatch.json"
            spec_path = root / "spec.json"
            config_path.write_text(
                json.dumps(
                    {
                        "colo": "fal",
                        "catalog_root": str(root),
                        "signal_sampling_command": "target/release/signal_sampling",
                        "servers": [
                            {
                                "name": "local-historical",
                                "market_data_root": str(root / "market_data"),
                                "output_root": str(root / "outputs"),
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            spec_path.write_text(
                json.dumps(
                    {
                        "start_ts": "2026-06-01T00:00:00Z",
                        "end_ts": "2026-06-01T01:00:00Z",
                        "feeds": [{"instrument": "COINBASE.MONUSD"}],
                    }
                ),
                encoding="utf-8",
            )

            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                with self.assertRaises(SystemExit) as ctx:
                    main(
                        [
                            "signal-sampling",
                            "--config",
                            str(config_path),
                            "--spec",
                            str(spec_path),
                            "--max-workers",
                            "0",
                        ]
                    )
            self.assertEqual(ctx.exception.code, 2)

            stdout = io.StringIO()
            with (
                mock.patch(
                    "monte.signal_sampling.historical_dispatch.execute_plan",
                    return_value=[subprocess.CompletedProcess(["ok"], 0, "", "")],
                ) as mock_exec,
                contextlib.redirect_stdout(stdout),
            ):
                rc = main(
                    [
                        "signal-sampling",
                        "--config",
                        str(config_path),
                        "--spec",
                        str(spec_path),
                        "--execute",
                        "--max-workers",
                        "2",
                    ]
                )
            self.assertEqual(rc, 0)
            mock_exec.assert_called_once()
            self.assertEqual(mock_exec.call_args.kwargs["max_workers"], 2)

    @staticmethod
    def _write_manifest(
        root: Path,
        exchange: str,
        instrument: str,
        channel: str,
        date: str,
    ) -> None:
        # The config's catalog_root is a base; fal's manifests are under it.
        path = root / "fal" / exchange / instrument / channel / date
        path.mkdir(parents=True)
        (path / "manifest.json").write_text(
            json.dumps({"segments": []}),
            encoding="utf-8",
        )


if __name__ == "__main__":
    unittest.main()
