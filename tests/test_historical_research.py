from __future__ import annotations

import contextlib
import hashlib
import io
import json
from pathlib import Path
import shlex
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import Mock, patch

from monte.fitting import read_sample_table
from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    EndSampler,
    SignalSampling,
    SignalSamplingSpec,
    TimeLookahead,
    TradeSampler,
    load_npy_samples,
)
from monte.signal_sampling.historical_research import (
    HistoricalResearchClient,
    HistoricalResearchConfig,
    RemoteHistoricalResearchClient,
    RemoteHistoricalResearchConfig,
    _concatenate_csv_shards,
    _run_checked,
    partitions_for_range,
)
from monte.simulation_research import SimulationResearch
from monte.signal_sampling.sampling import _sampling_command_and_binary, _sampling_env
from monte.signals import BlockchainAttr, BookField, Midpoint, Now
from monte.strategy import (
    Quoter,
    SimulationCase,
    SIMULATION_CSVS,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from tests.simulator_latency import receive_latency


def _as_service_user(command: str, user: str = "monte") -> str:
    """Return the inner command from a `sudo -u <user> -H sh -c` wrapper."""
    argv = shlex.split(command)
    if argv[:6] != ["sudo", "-u", user, "-H", "sh", "-c"] or len(argv) != 7:
        raise AssertionError(f"not run as {user}: {command}")
    return argv[6]


class HistoricalResearchTests(unittest.TestCase):
    def test_run_checked_includes_stdout_and_stderr_on_failure(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "historical research command failed") as error:
            _run_checked(
                [
                    "python3",
                    "-c",
                    (
                        "import sys; "
                        "print('out text'); "
                        "print('err text', file=sys.stderr); "
                        "sys.exit(7)"
                    ),
                ]
            )

        message = str(error.exception)
        self.assertIn("returncode: 7", message)
        self.assertIn("out text", message)
        self.assertIn("err text", message)

    def test_partitions_for_range_splits_by_day_and_deduplicates(self) -> None:
        partitions = partitions_for_range(
            ["KURU1.MONUSDC", "KURU1.MONUSDC", "COINBASE.MONUSD"],
            start="2026-06-01T12:00:00Z",
            end="2026-06-03T00:30:00Z",
        )

        self.assertEqual(
            partitions,
            [
                "KURU/MONUSDC/default/2026-06-01",
                "KURU/MONUSDC/default/2026-06-02",
                "KURU/MONUSDC/default/2026-06-03",
                "COINBASE/MONUSD/default/2026-06-01",
                "COINBASE/MONUSD/default/2026-06-02",
                "COINBASE/MONUSD/default/2026-06-03",
            ],
        )

    def test_prefetch_downloads_manifest_then_sidecar_and_segment_when_manifest_missing(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            segment_body = b"segment"
            relative = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            commands: list[list[str]] = []
            client = HistoricalResearchClient(
                HistoricalResearchConfig(
                    colo="fal",
                    market_data_root=market_data_root,
                    catalog_root=catalog_root,
                    remote="hetzner:team-bucket",
                )
            )

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                commands.append(argv)
                if argv[1] == "copy":
                    # The market directory's sidecar, copied whole into it.
                    local_dir = Path(argv[-1])
                    local_dir.mkdir(parents=True, exist_ok=True)
                    (local_dir / "legacy-market.json").write_text("{}", encoding="utf-8")
                    return subprocess.CompletedProcess(argv, 0, "", "")
                local_path = Path(argv[3])
                local_path.parent.mkdir(parents=True, exist_ok=True)
                if local_path.name == "manifest.json":
                    local_path.write_text(
                        json.dumps(
                            {
                                "segments": [
                                    {
                                        "path": relative,
                                        "start_ns": 100,
                                        "end_ns": 200,
                                        "closed": True,
                                        "byte_size": len(segment_body),
                                        "sha256": hashlib.sha256(segment_body).hexdigest(),
                                    }
                                ]
                            }
                        ),
                        encoding="utf-8",
                    )
                else:
                    local_path.write_bytes(segment_body)
                return subprocess.CompletedProcess(argv, 0, "", "")

            plans = client.prefetch(
                ["COINBASE.MONUSD"],
                start="2026-06-20T00:00:00Z",
                end="2026-06-20T00:01:00Z",
                runner=fake_runner,
            )

            self.assertEqual(len(plans), 2)
            self.assertEqual([action.kind for action in plans[0].actions], ["download_manifest"])
            self.assertEqual(
                [action.kind for action in plans[1].actions], ["download_sidecar", "download_segment"]
            )
            self.assertEqual([command[1] for command in commands], ["copyto", "copy", "copyto"])
            self.assertEqual(commands[1][-2], "hetzner:team-bucket/fal/market-data/v1/coinbase/events/MON-USD")
            self.assertTrue((market_data_root / relative).exists())
            self.assertTrue((market_data_root / "coinbase/events/MON-USD/legacy-market.json").exists())

    def test_signal_sampling_invokes_sampling_binary_with_market_data_env(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "fake_signal_sampling.py"
            output_path = root / "samples.csv"
            binary.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json",
                        "import os",
                        "import pathlib",
                        "import sys",
                        "payload = json.loads(sys.stdin.read())",
                        "path = pathlib.Path(payload['output_path'])",
                        "path.write_text('timestamp,mid\\n1,2\\n', encoding='utf-8')",
                        "print(os.environ['MARKET_DATA_ROOT'])",
                    ]
                ),
                encoding="utf-8",
            )
            binary.chmod(0o755)

            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts="2026-06-20T00:00:00Z",
                end_ts="2026-06-20T00:01:00Z",
            )
            client = HistoricalResearchClient(
                HistoricalResearchConfig(
                    colo="fal",
                    market_data_root=root / "market_data",
                    catalog_root=root / "catalog",
                    signal_sampling_binary_path=binary,
                )
            )

            result = client.sample_signals(spec, output_path=output_path, fetch=False)

            self.assertEqual(result.stdout.strip(), str(root / "market_data"))
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "timestamp,mid\n1,2\n",
            )

    def test_sample_signals_passes_output_path_flag_only_when_explicit(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            binary = root / "fake_signal_sampling.py"
            binary.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json, sys",
                        "json.loads(sys.stdin.read())",
                        "print(json.dumps(sys.argv[1:]))",
                    ]
                ),
                encoding="utf-8",
            )
            binary.chmod(0o755)

            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts="2026-06-20T00:00:00Z",
                end_ts="2026-06-20T00:01:00Z",
            )
            client = HistoricalResearchClient(
                HistoricalResearchConfig(
                    colo="fal",
                    market_data_root=root / "market_data",
                    catalog_root=root / "catalog",
                    signal_sampling_binary_path=binary,
                )
            )

            # Raw JSON dict spec without explicit output_path must not receive --output-path.
            dict_spec = {**spec.to_dict(), "output_path": str(output_path)}
            dict_result = client.sample_signals(dict_spec, fetch=False)
            self.assertEqual(json.loads(dict_result.stdout), [])

            # Explicit output_path argument is passed via --output-path.
            explicit_result = client.sample_signals(
                dict_spec,
                output_path=output_path,
                fetch=False,
            )
            self.assertEqual(
                json.loads(explicit_result.stdout),
                ["--output-path", str(output_path)],
            )

    def test_remote_sampling_prefetches_on_host_and_copies_result_back(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                name="coinbase_demo",
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts="2026-06-21T05:45:00Z",
                end_ts="2026-06-21T05:49:00Z",
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="tok",
                    remote="hetzner:your-bucket-name",
                    remote_rclone_config_path="/etc/monte/rclone.conf",
                    remote_output_root="/data/historical_outputs",
                )
            )
            commands: list[list[str]] = []
            uploaded_spec: dict[str, object] | None = None

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                nonlocal uploaded_spec
                commands.append(argv)
                if argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    Path(argv[-1]).write_text("timestamp,mid\n1,2\n", encoding="utf-8")
                if argv[0] == "scp" and str(argv[-1]).startswith("monte@"):
                    uploaded_spec = json.loads(Path(argv[-2]).read_text(encoding="utf-8"))
                return subprocess.CompletedProcess(argv, 0, "", "")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                result = client.sample_signals(
                    spec,
                    output_path=output_path,
                    runner=fake_runner,
                )

            self.assertEqual(result.returncode, 0)
            progress = stdout.getvalue()
            self.assertRegex(
                progress,
                r"remote sampling completed at .+ in \d+\.\d{3}s",
            )
            self.assertRegex(
                progress,
                rf"remote sampling copied back to {output_path} in \d+\.\d{{3}}s",
            )
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "timestamp,mid\n1,2\n",
            )
            self.assertIsNotNone(uploaded_spec)
            assert uploaded_spec is not None
            remote_dir, _, table = str(uploaded_spec["output_path"]).rpartition("/")
            self.assertRegex(remote_dir, r"^/data/historical_outputs/coinbase_demo_[0-9a-f]{32}$")
            self.assertEqual(table, "samples.csv")

            raw_ssh_commands = [command[-1] for command in commands if command[0] == "ssh"]
            self.assertTrue(
                any(command.startswith("mkdir -m 0700 /tmp/monte-research-") for command in raw_ssh_commands)
            )
            install_cmd = next(
                command for command in raw_ssh_commands if f"mkdir -p {remote_dir}" in command
            )
            self.assertIn(f"sudo -u monte -H sh -c 'mkdir -p {remote_dir}'", install_cmd)
            self.assertIn(f"sudo -u monte -H sh -c 'cat > {remote_dir}/spec.json'", install_cmd)
            self.assertIn("rm -rf /tmp/monte-research-", install_cmd)
            # scp uploads go only to the private staging dir, never directly into /data/historical_outputs.
            scp_uploads = [command[-1] for command in commands if command[0] == "scp" and str(command[-1]).startswith("monte@")]
            self.assertTrue(scp_uploads)
            for dest in scp_uploads:
                self.assertIn(":/tmp/monte-research-", dest)

            ssh_commands = [
                _as_service_user(command[-1])
                for command in commands
                if command[0] == "ssh"
                and not command[-1].startswith("mkdir -m 0700 /tmp/monte-research-")
                and "; rm -rf /tmp/monte-research-" not in command[-1]
            ]
            prefetch_run = next(
                command
                for command in ssh_commands
                if "scripts/signal_sampling/historical_research.py prefetch" in command
            )
            # A tok job fetches tok's prefixes into tok's trees.
            self.assertIn("--market-data-root /data/market_data/tok", prefetch_run)
            self.assertIn("--catalog-root /data/monte-catalog/tok", prefetch_run)
            self.assertIn("--remote hetzner:your-bucket-name --colo tok", prefetch_run)
            self.assertIn("RCLONE_CONFIG=/etc/monte/rclone.conf", prefetch_run)
            self.assertNotIn("--require-end-coverage", prefetch_run)
            self.assertIn("--instrument COINBASE.MONUSD", prefetch_run)
            remote_run = next(command for command in ssh_commands if "target/release/signal_sampling" in command)
            self.assertNotIn("scripts/signal_sampling/historical_research.py prefetch", remote_run)
            self.assertIn(
                f"MARKET_DATA_ROOT=/data/market_data/tok target/release/signal_sampling --spec {remote_dir}/spec.json",
                remote_run,
            )
            # The folder is removed only once the samples are copied back.
            self.assertEqual(commands[-2][0], "scp")
            self.assertEqual(_as_service_user(commands[-1][-1]), f"rm -rf -- {remote_dir}")

    def test_each_sampling_gets_its_own_remote_folder(self) -> None:
        mid = Midpoint("COINBASE.MONUSD")
        client = RemoteHistoricalResearchClient(RemoteHistoricalResearchConfig(host="research", colo="fal"))

        def folder(name: str | None) -> str:
            spec = SignalSamplingSpec(
                name=name,
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler("COINBASE.MONUSD")],
                start_ts=0,
                end_ts=100,
            )
            with patch.object(client, "_upload_remote_files", side_effect=StopIteration) as upload:
                with self.assertRaises(StopIteration):
                    client.sample_signals(spec, output_path="samples.csv")
            remote_dir = upload.call_args.args[1][0]
            parent, _, job_id = remote_dir.rpartition("/")
            self.assertEqual(parent, "/data/historical_outputs")
            return job_id

        for name in ("baseline", None, "...", "n" * 300, "\u00e9" * 300):
            with self.subTest(name=name):
                first, second = folder(name), folder(name)
                self.assertNotEqual(first, second)
                self.assertLessEqual(len(first.encode()), 255)

    def test_failed_remote_sampling_keeps_its_folder(self) -> None:
        mid = Midpoint("COINBASE.MONUSD")
        spec = SignalSamplingSpec(
            name="baseline",
            signals=[mid],
            output_signals=[mid],
            samplers=[BookSampler("COINBASE.MONUSD")],
            start_ts=0,
            end_ts=100,
        )
        client = RemoteHistoricalResearchClient(RemoteHistoricalResearchConfig(host="research", colo="fal"))
        commands: list[list[str]] = []

        def failing_copy(argv: list[str]) -> subprocess.CompletedProcess[str]:
            commands.append(argv)
            if argv[0] == "scp" and str(argv[-1]).endswith("samples.csv"):
                raise RuntimeError("copy failed")
            return subprocess.CompletedProcess(argv, 0, "", "")

        with TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(RuntimeError, "copy failed"):
                client.sample_signals(
                    spec, output_path=Path(tmp) / "samples.csv", prefetch=False, runner=failing_copy
                )
        self.assertFalse(any("rm -rf -- " in command[-1] for command in commands))

    def test_remote_sampling_can_skip_prefetch(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                name="coinbase_demo",
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts="2026-06-21T05:45:00Z",
                end_ts="2026-06-21T05:49:00Z",
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote="hetzner:your-bucket-name",
                    remote_rclone_config_path="/etc/monte/rclone.conf",
                    remote_output_root="/data/historical_outputs",
                )
            )
            commands: list[list[str]] = []

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                commands.append(argv)
                if argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    Path(argv[-1]).write_text("timestamp,mid\n1,2\n", encoding="utf-8")
                return subprocess.CompletedProcess(argv, 0, "", "")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                result = client.sample_signals(
                    spec,
                    output_path=output_path,
                    prefetch=False,
                    runner=fake_runner,
                )

            self.assertEqual(result.returncode, 0)
            self.assertIn("remote sampling completed at ", stdout.getvalue())
            self.assertIn("remote sampling copied back to ", stdout.getvalue())
            ssh_commands = [
                _as_service_user(command[-1])
                for command in commands
                if command[0] == "ssh"
                and not command[-1].startswith("mkdir -m 0700 /tmp/monte-research-")
                and "; rm -rf /tmp/monte-research-" not in command[-1]
            ]
            self.assertFalse(
                any("scripts/signal_sampling/historical_research.py prefetch" in c for c in ssh_commands),
                "no prefetch runs on the host",
            )
            remote_run = next(command for command in ssh_commands if "target/release/signal_sampling" in command)
            self.assertRegex(
                remote_run,
                "MARKET_DATA_ROOT=/data/market_data/fal target/release/signal_sampling "
                "--spec /data/historical_outputs/coinbase_demo_[0-9a-f]{32}/spec.json",
            )

    def test_remote_npy_sampling_matches_a_local_run(self) -> None:
        """Runs every remote command on this machine, with the real binary."""
        repo = Path(__file__).resolve().parents[1]
        instrument = "KURU1.MONUSDC"
        price = BookField(instrument, "bid", "price", 0)
        outputs = [Now(), BlockchainAttr(instrument, "TransactionHash"), price, BlockchainAttr(instrument, "BlockNumber")]
        spec = SignalSamplingSpec(
            name="typed",
            signals=outputs,
            output_signals=outputs,
            samplers=[ClockSampler(1000), TradeSampler(instrument)],
            lookaheads=[TimeLookahead(price, 5)],
            init_ts="2026-06-29T01:00:00Z",
            start_ts="2026-06-29T01:00:10Z",
            end_ts="2026-06-29T01:01:00Z",
            output_format="npy",
        )

        def run_locally(argv: list[str]) -> subprocess.CompletedProcess[str]:
            if argv[0] == "ssh":
                command = ["sh", "-c", argv[-1].replace("sudo -u monte -H ", "")]
            else:
                paths = [path.removeprefix("local:") for path in argv[-2:]]
                command = ["cp", *(["-r"] if "-r" in argv else []), *paths]
            return subprocess.run(command, check=True, capture_output=True, text=True)

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data = repo / "tests/fixtures/market_data"
            env = {"MARKET_DATA_ROOT": market_data, "SIGNAL_SAMPLING_ROOT": root / "local"}
            (local_path,) = SignalSampling.run(spec, env=env).output_paths
            (binary,), _ = _sampling_command_and_binary(None, _sampling_env(None))
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="local",
                    colo="fal",
                    repo_path=repo,
                    market_data_root=market_data,
                    remote_output_root=root / "remote",
                    signal_sampling_command=binary,
                )
            )
            remote_path, sharded_path = root / "copied" / "remote", root / "copied" / "sharded"
            with contextlib.redirect_stdout(io.StringIO()):
                client.sample_signals(spec, output_path=remote_path, prefetch=False, runner=run_locally)
                client.sample_signals_sharded(
                    spec,
                    output_path=sharded_path,
                    shard_duration_seconds=7,
                    lookahead_padding_seconds=6,
                    init_lookback_seconds=60,
                    prefetch=False,
                    runner=run_locally,
                )

            self.assertEqual(list((root / "remote").iterdir()), [])
            files = {path.name: path.read_bytes() for path in local_path.iterdir()}
            self.assertEqual(len(files), 7)
            self.assertEqual({path.name: path.read_bytes() for path in remote_path.iterdir()}, files)
            # A string that spans shards is stored once in each, so compare values.
            local, sharded = load_npy_samples(local_path), load_npy_samples(sharded_path)
            self.assertGreater(len(local.ts), 50)
            self.assertEqual(sharded.ts.tolist(), local.ts.tolist())
            self.assertEqual(sharded.schema, local.schema)
            self.assertEqual(sharded.values.tobytes(), local.values.tobytes())
            for ours, theirs in zip(sharded.arrays(), local.arrays(), strict=True):
                self.assertEqual(repr(ours.tolist()), repr(theirs.tolist()))
            self.assertTrue(read_sample_table(sharded_path).equals(read_sample_table(local_path)))
            self.assertEqual({path.name for path in remote_path.parent.iterdir()}, {"remote", "sharded"})

            # A remote copy can replace a local managed table without touching
            # its metadata. The next local run must restore the original window.
            shorter = {**spec.to_dict(), "end_ts": "2026-06-29T01:00:30Z"}
            with contextlib.redirect_stdout(io.StringIO()):
                client.sample_signals(shorter, output_path=local_path, prefetch=False, runner=run_locally)
            self.assertLess(len(load_npy_samples(local_path).ts), len(local.ts))
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertNotIn("reused sampling", SignalSampling.run(spec, env=env).stdout)
            self.assertEqual(load_npy_samples(local_path).ts.tolist(), local.ts.tolist())

            taken = root / "samples.csv"
            taken.touch()
            with self.assertRaisesRegex(ValueError, "npy output needs a directory"):
                client.sample_signals(spec, output_path=taken, runner=self.fail)

            csv_spec = spec.to_dict()
            del csv_spec["output_format"]
            with self.assertRaisesRegex(ValueError, "CSV output needs a file"):
                client.sample_signals(csv_spec, output_path=remote_path, runner=self.fail)
            csv_spec["output_format"] = "csv"
            with self.assertRaisesRegex(ValueError, "CSV output needs a file"):
                client.sample_signals_sharded(
                    csv_spec, output_path=remote_path, shard_duration_seconds=7, runner=self.fail
                )

    def test_remote_sampling_sharded_trims_overlaps_and_concatenates_csv(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                name="coinbase_demo",
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts=0,
                end_ts=10_000_000_000,
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote_output_root="/data/historical_outputs",
                )
            )
            uploaded_specs: list[dict[str, object]] = []

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[0] == "scp" and str(argv[-1]).startswith("monte@"):
                    uploaded_specs.append(
                        json.loads(Path(argv[-2]).read_text(encoding="utf-8"))
                    )
                if argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    shard_name = Path(argv[-1]).name
                    rows_by_shard = {
                        "shard-0000.csv": "timestamp,mid\n0,10\n3000000000,13\n4000000000,14\n",
                        "shard-0001.csv": "timestamp,mid\n4000000000,24\n7000000000,27\n8000000000,28\n",
                        "shard-0002.csv": "timestamp,mid\n8000000000,38\n9000000000,39\n10000000000,40\n",
                    }
                    Path(argv[-1]).write_text(rows_by_shard[shard_name], encoding="utf-8")
                return subprocess.CompletedProcess(argv, 0, "", "")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                result = client.sample_signals_sharded(
                    spec,
                    output_path=output_path,
                    shard_duration_seconds=4,
                    lookahead_padding_seconds=1,
                    init_lookback_seconds=2,
                    prefetch=False,
                    runner=fake_runner,
                )

            self.assertEqual(result.returncode, 0)
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "timestamp,mid\n"
                "0,10\n"
                "3000000000,13\n"
                "4000000000,24\n"
                "7000000000,27\n"
                "8000000000,38\n"
                "9000000000,39\n",
            )
            self.assertIn("remote sharded sampling wrote 6 rows", stdout.getvalue())
            self.assertEqual(
                [
                    (
                        spec_payload["name"],
                        spec_payload["init_ts"],
                        spec_payload["start_ts"],
                        spec_payload["end_ts"],
                    )
                    for spec_payload in uploaded_specs
                ],
                [
                    ("coinbase_demo_shard_0000", 0, 0, 5_000_000_000),
                    (
                        "coinbase_demo_shard_0001",
                        2_000_000_000,
                        4_000_000_000,
                        9_000_000_000,
                    ),
                    (
                        "coinbase_demo_shard_0002",
                        6_000_000_000,
                        8_000_000_000,
                        10_000_000_000,
                    ),
                ],
            )

    def test_remote_sampling_sharded_rejects_end_sampler(self) -> None:
        instrument = "COINBASE.MONUSD"
        mid = Midpoint(instrument)
        client = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig(
                host="hetzner",
                user="monte",
                repo_path="/srv/monte",
                colo="fal",
                remote_output_root="/data/historical_outputs",
            )
        )
        runner = Mock()
        with TemporaryDirectory() as tmp:
            output_path = Path(tmp) / "samples.csv"
            for samplers in (
                [EndSampler()],
                [BookSampler(instrument, bbo_price_only=True), EndSampler()],
            ):
                spec = SignalSamplingSpec(
                    signals=[mid],
                    output_signals=[mid],
                    samplers=samplers,
                    start_ts=0,
                    end_ts=10_000_000_000,
                )
                with self.subTest(samplers=samplers), self.assertRaisesRegex(
                    ValueError, "EndSampler"
                ):
                    client.sample_signals_sharded(
                        spec,
                        output_path=output_path,
                        shard_duration_seconds=4,
                        prefetch=False,
                        runner=runner,
                    )
            self.assertFalse(output_path.exists())
        runner.assert_not_called()

    def test_remote_sampling_sharded_parallel_prefetches_once_runs_concurrently_and_preserves_order(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                name="coinbase_parallel",
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts=10_000_000_000,
                end_ts=20_000_000_000,
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote_output_root="/data/historical_outputs",
                )
            )
            prefetch_cmds: list[str] = []
            sampling_cmds: list[str] = []
            lock = threading.Lock()
            barrier = threading.Barrier(3, timeout=5.0)
            barrier_hit = threading.Event()

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[0] == "ssh":
                    cmd = argv[-1]
                    if "historical_research.py prefetch" in cmd:
                        with lock:
                            prefetch_cmds.append(cmd)
                    elif "target/release/signal_sampling" in cmd:
                        with lock:
                            sampling_cmds.append(cmd)
                        barrier.wait()
                        barrier_hit.set()
                elif argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    shard_name = Path(argv[-1]).name
                    rows_by_shard = {
                        "shard-0000.csv": "timestamp,mid\n10000000000,10\n13000000000,13\n14000000000,14\n",
                        "shard-0001.csv": "timestamp,mid\n14000000000,24\n17000000000,27\n18000000000,28\n",
                        "shard-0002.csv": "timestamp,mid\n18000000000,38\n19000000000,39\n20000000000,40\n",
                    }
                    Path(argv[-1]).write_text(rows_by_shard[shard_name], encoding="utf-8")
                return subprocess.CompletedProcess(argv, 0, "", "")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                result = client.sample_signals_sharded(
                    spec,
                    output_path=output_path,
                    shard_duration_seconds=4,
                    lookahead_padding_seconds=1,
                    init_lookback_seconds=2,
                    prefetch=True,
                    refresh_manifest=True,
                    runner=fake_runner,
                    max_workers=3,
                )

            self.assertEqual(result.returncode, 0)
            self.assertTrue(barrier_hit.is_set())
            self.assertEqual(len(prefetch_cmds), 1)
            self.assertIn("--start 8000000000", prefetch_cmds[0])
            self.assertIn("--end 20000000000", prefetch_cmds[0])
            self.assertIn("--refresh-manifest", prefetch_cmds[0])
            self.assertEqual(len(sampling_cmds), 3)
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "timestamp,mid\n"
                "10000000000,10\n"
                "13000000000,13\n"
                "14000000000,24\n"
                "17000000000,27\n"
                "18000000000,38\n"
                "19000000000,39\n",
            )

            # prefetch=False skips upfront prefetch too.
            prefetch_cmds.clear()
            sampling_cmds.clear()
            barrier.reset()
            barrier_hit.clear()
            with contextlib.redirect_stdout(io.StringIO()):
                client.sample_signals_sharded(
                    spec,
                    output_path=output_path,
                    shard_duration_seconds=4,
                    prefetch=False,
                    runner=fake_runner,
                    max_workers=3,
                )
            self.assertEqual(len(prefetch_cmds), 0)
            self.assertTrue(barrier_hit.is_set())

    def test_remote_sampling_sharded_parallel_cancels_queued_shards_on_error(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_path = root / "samples.csv"
            instrument = "COINBASE.MONUSD"
            mid = Midpoint(instrument)
            spec = SignalSamplingSpec(
                name="coinbase_fail",
                signals=[mid],
                output_signals=[mid],
                samplers=[BookSampler(instrument, bbo_price_only=True)],
                start_ts=0,
                end_ts=6_000_000_000,
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote_output_root="/data/historical_outputs",
                )
            )
            started_shards: list[str] = []
            lock = threading.Lock()
            failed_event = threading.Event()
            gate = threading.Event()

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[0] == "ssh" and "target/release/signal_sampling" in argv[-1]:
                    cmd = argv[-1]
                    with lock:
                        started_shards.append(cmd)
                    if "shard_0001" in cmd:
                        failed_event.set()
                        raise subprocess.CalledProcessError(1, argv)
                    if "shard_0000" in cmd:
                        failed_event.wait(timeout=5.0)
                    gate.wait(timeout=0.05)
                return subprocess.CompletedProcess(argv, 0, "", "")

            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(subprocess.CalledProcessError):
                    client.sample_signals_sharded(
                        spec,
                        output_path=output_path,
                        shard_duration_seconds=1,
                        prefetch=False,
                        runner=fake_runner,
                        max_workers=2,
                    )

            self.assertLess(len(started_shards), 6)
            self.assertFalse(output_path.exists())

    def test_remote_sampling_sharded_parallel_rejects_invalid_max_workers_and_cargo_run(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing_dir_output = root / "never_created" / "samples.csv"
            spec = {
                "name": "validation_test",
                "start_ts": 1_000_000_000_000,
                "end_ts": 1_003_000_000_000,
                "feeds": [{"instrument": "COINBASE.MONUSD"}],
                "samplers": [{"type": "TimeSampler", "interval_seconds": 1.0}],
                "signals": [
                    {"type": "Midpoint", "instrument": "COINBASE.MONUSD", "id": "mid"}
                ],
                "lookaheads": [],
            }
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(host="hetzner", colo="fal")
            )
            for bad_workers in (0, -1, True, False, 2.5):
                with self.subTest(bad_workers=bad_workers):
                    with self.assertRaises(ValueError):
                        client.sample_signals_sharded(
                            spec,
                            output_path=missing_dir_output,
                            shard_duration_seconds=1.0,
                            max_workers=bad_workers,  # type: ignore[arg-type]
                        )

            for bad_cmd in (
                "cargo run --release -p monte-signal-sampling --bin signal_sampling --",
                "/usr/bin/cargo +nightly run --release --bin signal_sampling --",
                "cargo build --release && target/release/signal_sampling",
            ):
                with self.subTest(bad_cmd=bad_cmd):
                    cargo_client = RemoteHistoricalResearchClient(
                        RemoteHistoricalResearchConfig(
                            host="hetzner",
                            colo="fal",
                            signal_sampling_command=bad_cmd,
                        )
                    )
                    with self.assertRaisesRegex(ValueError, "prebuilt signal_sampling_command"):
                        cargo_client.sample_signals_sharded(
                            spec,
                            output_path=missing_dir_output,
                            shard_duration_seconds=1.0,
                            max_workers=2,
                        )
            self.assertFalse(missing_dir_output.parent.exists())

    def test_remote_simulation_runs_on_host_and_copies_archive_back(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            output = SimulationOutput(root, {"fills", "states"})
            valuation = Midpoint("COINBASE.MONUSD")
            quoter = Quoter(
                valuation=valuation,
                instrument="KURU1.MONUSDC",
                quantity=1000,
                iterations_widen=3,
                iterations_max=3,
                baseline_edge_bps=0.5,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0,
            )
            simulation = StrategySimulation(
                strategy=Strategy(
                    actors=[quoter],
                    pnl_mark_signal=valuation,
                    pnl_monitor_params={
                        "drawdown_reduce": 500,
                        "drawdown_shutdown": 1000,
                    },
                ),
                market_data_root=Path("/local/market_data"),
                start_ns=1782018000000000000,
                end_ns=1782018300000000000,
                output=output,
                simulator=SimulatorConfig("KURU1.MONUSDC", receive_latency(0)),
                instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU1.MONUSDC": 0.000001},
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote="hetzner:your-bucket-name",
                    remote_rclone_config_path="/etc/monte/rclone.conf",
                    remote_output_root="/data/historical_outputs",
                )
            )
            commands: list[list[str]] = []
            uploaded_files: dict[str, dict[str, object]] = {}

            def write_result_archive(path: Path) -> None:
                with tarfile.open(path, "w:gz") as archive:
                    for name, text in {
                        "fills.csv": "timestamp,response_type,response_detail\n1,fill,\n",
                        "states.csv": "timestamp,state\n1,normal\n",
                        "summary.json": json.dumps(
                            {
                                "pnl": 0.0,
                                "closed_usd": 0.0,
                                "instr_stats": {
                                    "KURU1.MONUSDC": {
                                        "ending_position": 0.0,
                                        "num_fills": 0,
                                        "num_submit_attempts": 1,
                                        "num_submit_rejects": 0,
                                        "num_submit_successes": 1,
                                        "num_cancel_attempts": 0,
                                        "num_cancel_rejects": 0,
                                        "num_cancel_successes": 0,
                                        "min_position": 0.0,
                                        "max_position": 0.0,
                                        "ending_mark_price": 0.0,
                                    }
                                },
                            }
                        ),
                    }.items():
                        data = text.encode("utf-8")
                        info = tarfile.TarInfo(name)
                        info.size = len(data)
                        archive.addfile(info, io.BytesIO(data))

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                commands.append(argv)
                if argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    write_result_archive(Path(argv[-1]))
                if argv[0] == "scp" and str(argv[-1]).startswith("monte@"):
                    local_path = Path(argv[-2])
                    uploaded_files[local_path.name] = json.loads(
                        local_path.read_text(encoding="utf-8")
                    )
                stderr = ""
                if "summary.json" in argv[-1] and argv[0] == "ssh":
                    stderr = "Compiling monte\nMONTE_SIM_WARNING: no recorded tick\n"
                return subprocess.CompletedProcess(argv, 0, "", stderr)

            stdout = io.StringIO()
            # CSVs an earlier run left that this one does not ask for.
            for name in ("actions.csv", "responses.csv"):
                (root / name).write_text("stale\n", encoding="utf-8")
            review = SimulationResearch(root / "review", "Test export", "Remote replay")
            with (
                contextlib.redirect_stdout(stdout),
                self.assertWarnsRegex(UserWarning, "^no recorded tick$") as warned,
            ):
                result = client.run_simulation(simulation, runner=fake_runner, research=review)
            self.assertEqual(warned.filename, __file__)
            self.assertIn("MONTE_SIM_WARNING: no recorded tick", result.stderr)
            self.assertEqual(json.loads((review.directory / "summary.json").read_text()), result.summary)
            self.assertTrue((review.directory / "research.json").is_file())
            self.assertNotIn("strategy_path", (review.directory / "simulation.json").read_text())

            self.assertEqual(
                result.summary["instr_stats"]["KURU1.MONUSDC"]["num_submit_attempts"],
                1,
            )
            self.assertEqual(
                output.fills_csv.read_text(),
                "timestamp,response_type,response_detail\n1,fill,\n",
            )
            self.assertEqual(
                output.states_csv.read_text(),
                "timestamp,state\n1,normal\n",
            )
            self.assertFalse((root / "actions.csv").exists())
            self.assertFalse((root / "responses.csv").exists())
            self.assertEqual(
                (root / "summary.json").read_text(),
                json.dumps(
                    {
                        "pnl": 0.0,
                        "closed_usd": 0.0,
                        "instr_stats": {
                            "KURU1.MONUSDC": {
                                "ending_position": 0.0,
                                "num_fills": 0,
                                "num_submit_attempts": 1,
                                "num_submit_rejects": 0,
                                "num_submit_successes": 1,
                                "num_cancel_attempts": 0,
                                "num_cancel_rejects": 0,
                                "num_cancel_successes": 0,
                                "min_position": 0.0,
                                "max_position": 0.0,
                                "ending_mark_price": 0.0,
                            }
                        },
                    }
                ),
            )
            progress = stdout.getvalue()
            self.assertIn("remote simulation completed at ", progress)
            self.assertIn("remote simulation copied back to ", progress)
            self.assertIn("simulation.json", uploaded_files)
            self.assertIn("strategy.json", uploaded_files)
            uploaded_spec = uploaded_files["simulation.json"]
            uploaded_strategy = uploaded_files["strategy.json"]
            job_id = Path(uploaded_spec["strategy_path"]).parent.name
            self.assertRegex(
                job_id,
                r"^simulation_KURU1\.MONUSDC_1782018000000000000_1782018300000000000_[0-9a-f]{15}$",
            )
            self.assertNotIn("strategy", uploaded_spec)
            self.assertEqual(uploaded_strategy["actors"][0]["type"], "Quoter")
            self.assertEqual(uploaded_spec["market_data_root"], "/data/market_data/fal")
            self.assertEqual(
                uploaded_spec["strategy_path"],
                (
                    "/data/historical_outputs/"
                    f"{job_id}/"
                    "strategy.json"
                ),
            )
            self.assertEqual(
                uploaded_spec["output"],
                {
                    "fills_csv": (
                        "/data/historical_outputs/"
                        f"{job_id}/"
                        "fills.csv"
                    ),
                    "states_csv": (
                        "/data/historical_outputs/"
                        f"{job_id}/"
                        "states.csv"
                    ),
                },
            )

            ssh_commands = [
                _as_service_user(command[-1])
                for command in commands
                if command[0] == "ssh"
                and not command[-1].startswith("mkdir -m 0700 /tmp/monte-research-")
                and "; rm -rf /tmp/monte-research-" not in command[-1]
            ]
            prefetch_run = next(
                command
                for command in ssh_commands
                if "scripts/signal_sampling/historical_research.py prefetch" in command
            )
            self.assertIn("--require-end-coverage", prefetch_run)
            self.assertIn("--instrument KURU1.MONUSDC", prefetch_run)
            self.assertIn("--instrument COINBASE.MONUSD", prefetch_run)
            remote_run = next(
                command
                for command in ssh_commands
                if "strategy_simulation" in command
            )
            self.assertIn(
                "MARKET_DATA_ROOT=/data/market_data/fal "
                "target/release/strategy_simulation "
                "--config /data/historical_outputs/"
                f"{job_id}/"
                "simulation.json",
                remote_run,
            )
            self.assertIn("summary.json", remote_run)
            self.assertIn("fills.csv states.csv summary.json", remote_run)
            self.assertIn("tar -czf", remote_run)

    def test_simulations_of_one_window_get_their_own_remote_folders(self) -> None:
        with TemporaryDirectory() as tmp:
            strategy_path = Path(tmp) / "strategy.json"
            case = {
                "strategy_path": str(strategy_path),
                "output": {"fills_csv": str(Path(tmp) / "fills.csv")},
            }
            spec = {
                "simulator": {"instrument": "KURU1.MONUSDC"},
                "instruments": ["KURU1.MONUSDC"],
                "start_ns": 1782018000000000000,
                "end_ns": 1782018300000000000,
                "market_data_root": "/overridden",
            }

            def folder(
                batch: bool, *, edge: int = 1, latency: int = 0, colo: str = "fal", **config
            ) -> str:
                strategy_path.write_text(json.dumps({"baseline_edge_bps": edge}))
                client = RemoteHistoricalResearchClient(
                    RemoteHistoricalResearchConfig(host="research", colo=colo, **config)
                )
                payload = {**spec, "order_latency_ns": latency}
                with patch.object(client, "_upload_remote_files", side_effect=StopIteration) as upload:
                    with self.assertRaises(StopIteration):
                        if batch:
                            payload["strategy_cases"] = [{"name": "test", **case}]
                            client.run_simulation_batch(payload)
                        else:
                            client.run_simulation({**payload, **case})
                return upload.call_args.args[1][0]

            for batch in (False, True):
                with self.subTest(batch=batch):
                    baseline = folder(batch)
                    self.assertEqual(baseline, folder(batch, market_data_root="/data/market_data/fal"))
                    self.assertNotEqual(baseline, folder(batch, edge=25))
                    self.assertNotEqual(baseline, folder(batch, latency=1))
                    self.assertNotEqual(baseline, folder(batch, market_data_root="/other"))
                    self.assertNotEqual(
                        baseline, folder(batch, colo="tok", market_data_root="/data/market_data/fal")
                    )
                    fallback = folder(batch, fallback_colos=("trds",))
                    self.assertNotEqual(
                        folder(batch, fallback_market_data_root="/data/market_data/trds"),
                        fallback,
                    )
                    self.assertNotEqual(
                        fallback,
                        folder(batch, fallback_colos=("trds",), fallback_market_data_root="/other"),
                    )

    def test_simulation_prefetch_covers_the_receive_lookahead(self) -> None:
        client = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig(
                host="hetzner",
                repo_path="/srv/monte",
                colo="fal",
                remote="hetzner:your-bucket-name",
            )
        )
        end_ns = 1782018300000000000
        for simulators, lookahead_ms in (
            ({"simulator": {"latency_model": {"fill_delta_vs_md_ms": -50}}}, 50),
            ({"simulators": [{"latency_model": {"fill_delta_vs_md_ms": -20}}, {"latency_model": {"fill_delta_vs_md_ms": -50}}, {}]}, 50),
            ({"simulator": {"latency_model": {"fill_delta_vs_md_ms": 20}}}, 0),
        ):
            with self.subTest(simulators=simulators):
                commands: list[list[str]] = []
                client._prefetch_simulation(
                    {"start_ns": end_ns - 10**9, "end_ns": end_ns, **simulators},
                    ["KURU1.MONUSDC"],
                    True,
                    False,
                    "default",
                    True,
                    commands.append,
                )
                self.assertIn(f"--end {end_ns + lookahead_ms * 1_000_000} ", commands[0][-1])

    def test_remote_simulation_batch_runs_on_host_and_copies_archive_back(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            valuation = Midpoint("COINBASE.MONUSD")

            def strategy(edge_bps: float) -> Strategy:
                return Strategy(
                    actors=[
                        Quoter(
                            valuation=valuation,
                            instrument="KURU1.MONUSDC",
                            quantity=1000,
                            iterations_widen=3,
                            iterations_max=3,
                            baseline_edge_bps=edge_bps,
                            prop_skew_entry=0,
                            prop_skew_exit=0,
                            prop_maintain=0,
                        )
                    ],
                    pnl_mark_signal=valuation,
                    pnl_monitor_params={
                        "drawdown_reduce": 500,
                        "drawdown_shutdown": 1000,
                    },
                )

            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        "edge_1",
                        strategy(1),
                        SimulationOutput(root / "edge_1", SIMULATION_CSVS),
                    ),
                    SimulationCase(
                        "edge_2",
                        strategy(2),
                        SimulationOutput(root / "edge_2"),
                    ),
                ],
                market_data_root=Path("/local/market_data"),
                start_ns=1782018000000000000,
                end_ns=1782018300000000000,
                simulator=SimulatorConfig("KURU1.MONUSDC", receive_latency(0)),
                instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU1.MONUSDC": 0.000001},
                config_json=root / "simulation.json",
            )
            client = RemoteHistoricalResearchClient(
                RemoteHistoricalResearchConfig(
                    host="hetzner",
                    user="monte",
                    repo_path="/srv/monte",
                    colo="fal",
                    remote="hetzner:your-bucket-name",
                    remote_rclone_config_path="/etc/monte/rclone.conf",
                    remote_output_root="/data/historical_outputs",
                )
            )
            commands: list[list[str]] = []
            uploaded_files: dict[str, dict[str, object]] = {}

            summary = {
                "strategies": {
                    "edge_1": {
                        "pnl": 0.0,
                        "closed_usd": 0.0,
                        "instr_stats": {
                            "KURU1.MONUSDC": {
                                "ending_position": 0.0,
                                "num_fills": 0,
                                "num_submit_attempts": 1,
                                "num_submit_rejects": 0,
                                "num_submit_successes": 1,
                                "num_cancel_attempts": 0,
                                "num_cancel_rejects": 0,
                                "num_cancel_successes": 0,
                                "min_position": 0.0,
                                "max_position": 0.0,
                                "ending_mark_price": 0.0,
                            }
                        },
                    },
                    "edge_2": {
                        "pnl": 1.0,
                        "closed_usd": 1.0,
                        "instr_stats": {
                            "KURU1.MONUSDC": {
                                "ending_position": 1000.0,
                                "num_fills": 1,
                                "num_submit_attempts": 2,
                                "num_submit_rejects": 0,
                                "num_submit_successes": 2,
                                "num_cancel_attempts": 1,
                                "num_cancel_rejects": 0,
                                "num_cancel_successes": 1,
                                "min_position": 0.0,
                                "max_position": 1000.0,
                                "ending_mark_price": 0.0,
                            }
                        },
                    },
                }
            }

            def write_result_archive(path: Path) -> None:
                with tarfile.open(path, "w:gz") as archive:
                    files = {
                        "edge_1/actions.csv": "timestamp,action_type\n1,submit\n",
                        "edge_1/responses.csv": (
                            "timestamp,response_type,response_detail\n1,accepted,\n"
                        ),
                        "edge_1/fills.csv": (
                            "timestamp,response_type,response_detail\n1,fill,\n"
                        ),
                        "edge_1/states.csv": "timestamp,state\n1,normal\n",
                        "summary.json": json.dumps(summary),
                    }
                    for name, text in files.items():
                        data = text.encode("utf-8")
                        info = tarfile.TarInfo(name)
                        info.size = len(data)
                        archive.addfile(info, io.BytesIO(data))

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                commands.append(argv)
                if argv[0] == "scp" and not str(argv[-1]).startswith("monte@"):
                    write_result_archive(Path(argv[-1]))
                if argv[0] == "scp" and str(argv[-1]).startswith("monte@"):
                    local_path = Path(argv[-2])
                    uploaded_files[local_path.name] = json.loads(
                        local_path.read_text(encoding="utf-8")
                    )
                stderr = ""
                if "summary.json" in argv[-1] and argv[0] == "ssh":
                    stderr = "Compiling monte\nMONTE_SIM_WARNING: no recorded tick\n"
                return subprocess.CompletedProcess(argv, 0, "", stderr)

            # CSVs an earlier run of edge_2 left, which this one does not ask for.
            (root / "edge_2").mkdir()
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                (root / "edge_2" / name).write_text("stale\n", encoding="utf-8")
            stdout = io.StringIO()
            review = SimulationResearch(root / "review", "Test export", "Remote replay", baseline="edge_1")
            with (
                contextlib.redirect_stdout(stdout),
                self.assertWarnsRegex(UserWarning, "^no recorded tick$") as warned,
            ):
                result = client.run_simulation_batch(batch, runner=fake_runner, research=review)
            self.assertEqual(warned.filename, __file__)
            self.assertIn("MONTE_SIM_WARNING: no recorded tick", result.stderr)
            self.assertEqual(json.loads((review.directory / "summary.json").read_text()), result.summary)
            self.assertTrue((review.directory / "research.json").is_file())
            self.assertNotIn("strategy_path", (review.directory / "simulation.json").read_text())

            self.assertEqual(result.summary, summary)
            self.assertEqual(
                (root / "edge_1" / "actions.csv").read_text(),
                "timestamp,action_type\n1,submit\n",
            )
            self.assertEqual(
                (root / "edge_1" / "fills.csv").read_text(),
                "timestamp,response_type,response_detail\n1,fill,\n",
            )
            # edge_2 did not ask for its CSVs.
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assertFalse((root / "edge_2" / name).exists(), name)
            self.assertEqual((root / "summary.json").read_text(), json.dumps(summary))
            # Each case also gets its own summary, as a local batch writes it.
            for name in ("edge_1", "edge_2"):
                self.assertEqual(
                    json.loads((root / name / "summary.json").read_text()),
                    summary["strategies"][name],
                )
            progress = stdout.getvalue()
            self.assertIn("remote simulation batch completed at ", progress)
            self.assertIn("remote simulation batch copied back to ", progress)

            uploaded_spec = uploaded_files["simulation.json"]
            self.assertNotIn("output", uploaded_spec)
            self.assertEqual(
                [case["name"] for case in uploaded_spec["strategy_cases"]],
                ["edge_1", "edge_2"],
            )
            self.assertTrue(
                uploaded_spec["strategy_cases"][0]["strategy_path"].endswith(
                    "/edge_1/strategy.json"
                )
            )
            self.assertTrue(
                uploaded_spec["strategy_cases"][0]["output"]["fills_csv"].endswith(
                    "/edge_1/fills.csv"
                )
            )
            self.assertEqual(uploaded_spec["strategy_cases"][1]["output"], {})
            strategy_uploads = [
                name for name in uploaded_files if name.endswith("-strategy.json")
            ]
            self.assertEqual(len(strategy_uploads), 2)
            ssh_commands = [
                _as_service_user(command[-1])
                for command in commands
                if command[0] == "ssh"
                and not command[-1].startswith("mkdir -m 0700 /tmp/monte-research-")
                and "; rm -rf /tmp/monte-research-" not in command[-1]
            ]
            remote_run = next(
                command
                for command in ssh_commands
                if "strategy_simulation" in command
            )
            self.assertTrue(any("--require-end-coverage" in cmd for cmd in ssh_commands))
            self.assertIn("edge_1", remote_run)
            self.assertIn("edge_2", remote_run)
            self.assertIn("summary.json", remote_run)

    def test_remote_simulation_batch_preserves_case_and_batch_summaries(self) -> None:
        client = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig(host="research", colo="fal")
        )
        cases = {"edge_1": {"pnl": 1}, "edge_2": {"pnl": 2}}
        summary = {"strategies": cases}

        def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
            if argv[0] == "scp" and argv[-2].startswith("research:"):
                data = json.dumps(summary).encode()
                info = tarfile.TarInfo("summary.json")
                info.size = len(data)
                with tarfile.open(argv[-1], "w:gz") as archive:
                    archive.addfile(info, io.BytesIO(data))
            return subprocess.CompletedProcess(argv, 0, "", "")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            other_file = root / "batch_summary.json"
            other_file.write_text("keep me")
            outputs = {"edge_1": SimulationOutput(root), "edge_2": SimulationOutput(root / "edge_2")}
            spec = {
                "strategy_cases": [
                    {"name": name, "strategy": {}, "output": output.to_dict()}
                    for name, output in outputs.items()
                ],
                "instruments": ["KURU1.MONUSDC"],
                "start_ns": 1,
                "end_ns": 2,
            }
            with contextlib.redirect_stdout(io.StringIO()):
                result = client.run_simulation_batch(
                    spec, prefetch=False, prefetch_funding=False, runner=fake_runner
                )

            self.assertEqual(result.summary, summary)
            self.assertEqual(json.loads(result.stdout), summary)
            for name, output in outputs.items():
                self.assertEqual(json.loads(output.summary_json.read_text()), cases[name])
            self.assertEqual(other_file.read_text(), "keep me")


class ColoResearchConfigTests(unittest.TestCase):
    def test_a_config_defaults_to_its_colos_trees_and_prefixes(self) -> None:
        config = HistoricalResearchConfig(colo="tok", remote="hetzner:your-bucket-name")

        self.assertEqual(config.market_data_root, Path("/data/market_data/tok"))
        self.assertEqual(config.catalog_root, Path("/data/monte-catalog/tok"))
        self.assertEqual(config.object_store.data_prefix, "tok/market-data/v1")
        self.assertEqual(config.object_store.catalog_prefix, "tok/catalog/v1")

    def test_a_config_requires_a_valid_colo_name(self) -> None:
        with self.assertRaisesRegex(ValueError, "colo must be"):
            HistoricalResearchConfig(colo="NYC")

    def test_a_config_file_gives_bases_and_names_its_colo(self) -> None:
        config = HistoricalResearchConfig.from_dict(
            {"colo": "tok", "market_data_root": "/mnt/md", "catalog_root": "/mnt/cat"}
        )
        self.assertEqual(config.market_data_root, Path("/mnt/md/tok"))
        self.assertEqual(config.catalog_root, Path("/mnt/cat/tok"))
        with self.assertRaisesRegex(ValueError, "data_prefix is derived from colo"):
            HistoricalResearchConfig.from_dict(
                {"colo": "fal", "market_data_root": "/a", "catalog_root": "/b", "data_prefix": "x"}
            )

    def test_a_remote_config_reads_the_services_bases_for_the_chosen_colo(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "host.json").write_text(json.dumps({"host": "fal.example"}))
            (root / "services.json").write_text(
                json.dumps({"colo": "fal", "market_data_root": "/mnt/md", "rclone_remote": "h:b"})
            )
            config = RemoteHistoricalResearchConfig.from_deployment_files(
                root / "host.json", root / "services.json", colo="tok"
            )
        self.assertEqual(config.colo, "tok")
        self.assertIsNone(config.user)
        self.assertEqual(config.ssh_target, "fal.example")
        self.assertEqual(config.service_user, "monte")
        self.assertEqual(str(config.market_data_root), "/mnt/md/tok")
        self.assertEqual(str(config.catalog_root), "/data/monte-catalog/tok")

    def test_remote_config_defaults_away_from_root_and_rejects_invalid_service_users(self) -> None:
        config = RemoteHistoricalResearchConfig(host="hetzner", colo="fal")
        self.assertIsNone(config.user)
        self.assertEqual(config.ssh_target, "hetzner")
        self.assertEqual(config.service_user, "monte")

        for bad_user in ("root", " root ", "#0", "#00", "0", "-u", "", "   ", "monte;id"):
            with self.subTest(bad_user=bad_user):
                with self.assertRaises(ValueError):
                    RemoteHistoricalResearchConfig(
                        host="hetzner", colo="fal", service_user=bad_user
                    )

    def test_remote_config_from_deployment_files_reads_ssh_user_and_service_user(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "host.json").write_text(
                json.dumps({"host": "fal.example", "ssh_user": "deployer"})
            )
            (root / "services.json").write_text(
                json.dumps({"colo": "fal", "user": "trading"})
            )
            config = RemoteHistoricalResearchConfig.from_deployment_files(
                root / "host.json", root / "services.json", colo="fal"
            )
        self.assertEqual(config.user, "deployer")
        self.assertEqual(config.ssh_target, "deployer@fal.example")
        self.assertEqual(config.service_user, "trading")
        client = RemoteHistoricalResearchClient(config)
        wrapped = client._ssh_argv("echo ok")[-1]
        self.assertEqual(_as_service_user(wrapped, user="trading"), "echo ok")

    def test_remote_config_from_deployment_files_rejects_empty_service_user(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "host.json").write_text(json.dumps({"host": "fal.example"}))
            (root / "services.json").write_text(json.dumps({"colo": "fal", "user": ""}))
            with self.assertRaises(ValueError):
                RemoteHistoricalResearchConfig.from_deployment_files(
                    root / "host.json", root / "services.json", colo="fal"
                )


class ConcatenateCsvShardsTests(unittest.TestCase):
    def test_concatenate_csv_shards_handles_quotes_multiline_crlf_cr_and_blank_lines(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            shard0 = root / "shard-0000.csv"
            shard1 = root / "shard-0001.csv"
            shard2 = root / "shard-0002.csv"
            out = root / "combined.csv"

            # Empty shard is skipped cleanly.
            shard0.write_bytes(b"")
            # Multiline quoted header + CRLF, blank lines (\n, \r\n, \r), quoted &
            # unquoted CRLF/CR rows, and a multiline quoted cell whose continuation
            # starts with a timestamp inside the shard window.
            shard1.write_bytes(
                b'timestamp,"note\ncol",val\r\n'
                b"\r\n"
                b"\n"
                b"\r"
                b'10,"a,b",1\r\n'
                b"12,plain_crlf,10\r\n"
                b'15,"say ""hi""",2\r'
                b"17,plain_cr,20\r"
                b'20,"line1\n25,fake",3\n'
                b"30,out_of_range,4"
            )
            # Second shard without trailing newline and header-matched.
            shard2.write_bytes(
                b'timestamp,"note\ncol",val\n'
                b"30,kept,5\n"
                b"35,no_eof_nl,6"
            )

            rows_written = _concatenate_csv_shards(
                [
                    (shard0, 0, 10),
                    (shard1, 10, 30),
                    (shard2, 30, 40),
                ],
                output_path=out,
            )

            self.assertEqual(rows_written, 7)
            self.assertEqual(
                out.read_bytes(),
                (
                    b'timestamp,"note\ncol",val\n'
                    b'10,"a,b",1\n'
                    b"12,plain_crlf,10\n"
                    b'15,"say ""hi""",2\n'
                    b"17,plain_cr,20\n"
                    b'20,"line1\n25,fake",3\n'
                    b"30,kept,5\n"
                    b"35,no_eof_nl,6\n"
                ),
            )

    def test_concatenate_csv_shards_handles_non_zero_timestamp_index_and_single_column(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            shard_a = root / "a.csv"
            shard_b = root / "b.csv"
            out_multi = root / "multi.csv"
            shard_a.write_text("sig,timestamp\n1.5,100\n2.5,200\n", encoding="utf-8")
            shard_b.write_text("sig,timestamp\n3.5,200\n4.5,250", encoding="utf-8")

            count = _concatenate_csv_shards(
                [(shard_a, 100, 200), (shard_b, 200, 300)],
                output_path=out_multi,
            )
            self.assertEqual(count, 3)
            self.assertEqual(
                out_multi.read_text(encoding="utf-8"),
                "sig,timestamp\n1.5,100\n3.5,200\n4.5,250\n",
            )

            shard_one = root / "one.csv"
            out_one = root / "one_out.csv"
            shard_one.write_text("timestamp\n10\n20\n30\n", encoding="utf-8")
            self.assertEqual(
                _concatenate_csv_shards([(shard_one, 10, 25)], output_path=out_one),
                2,
            )
            self.assertEqual(out_one.read_text(encoding="utf-8"), "timestamp\n10\n20\n")

    def test_concatenate_csv_shards_rejects_missing_timestamp_empty_or_header_mismatch(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            empty = root / "empty.csv"
            empty.write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "no CSV headers"):
                _concatenate_csv_shards([(empty, 0, 10)], output_path=root / "o0.csv")

            bad = root / "bad.csv"
            bad.write_text("a,b\n1,2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing timestamp column"):
                _concatenate_csv_shards([(bad, 0, 10)], output_path=root / "o1.csv")

            s1 = root / "s1.csv"
            s2 = root / "s2.csv"
            s1.write_text("timestamp,a\n1,2\n", encoding="utf-8")
            s2.write_text("timestamp,b\n5,6\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "header changed"):
                _concatenate_csv_shards(
                    [(s1, 0, 5), (s2, 5, 10)],
                    output_path=root / "o2.csv",
                )


if __name__ == "__main__":
    unittest.main()
