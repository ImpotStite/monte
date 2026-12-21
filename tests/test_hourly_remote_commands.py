from datetime import date
import os
import shlex
import unittest
from unittest import mock

from monte.market_stats import hourly_market_stats, hourly_spread, hourly_volume


DAY = date(2026, 6, 21)
BASE_ARGS = ["--remote-host", "hetzner", "--colo", "fal", "--date", DAY.isoformat()]
COMMANDS = (
    ("hourly_volume", hourly_volume.arg_parser, hourly_volume.remote_hourly_volume_command),
    ("hourly_spread", hourly_spread.arg_parser, hourly_spread.remote_hourly_spread_command),
    (
        "hourly_market_stats",
        hourly_market_stats.arg_parser,
        hourly_market_stats.remote_hourly_market_stats_command,
    ),
)


class HourlyRemoteCommandTests(unittest.TestCase):
    def test_remote_commands_run_over_ssh(self) -> None:
        for script, parser, build in COMMANDS:
            with self.subTest(script=script):
                argv = [*BASE_ARGS, "--instrument", "CRYSTAL.MONUSDC", "--format", "csv"]
                if script == "hourly_market_stats":
                    args = parser().parse_args(argv)
                    # Resolve the colo's default trees as main does.
                    with mock.patch.dict(os.environ):
                        os.environ.pop("MARKET_DATA_ROOT", None)
                        os.environ.pop("CATALOG_ROOT", None)
                        args.market_data_root = hourly_market_stats.default_market_data_root(args.colo)
                        args.catalog_root = hourly_market_stats.default_catalog_root(args.colo)
                else:
                    args = parser().parse_args([
                        *argv, "--market-data-root", "/data/market_data/fal",
                        "--catalog-root", "/data/monte-catalog/fal",
                    ])

                command = build(args, DAY)
                self.assertEqual(command[:2], ["ssh", "hetzner"])
                wrapped = shlex.split(command[-1])
                self.assertEqual(wrapped[:-1], ["sudo", "-u", "monte", "-H", "sh", "-c"])
                remote = wrapped[-1]
                self.assertIn("cd /srv/monte", remote)
                self.assertIn(f"PYTHONPATH=src python3 scripts/market_data/{script}.py", remote)
                self.assertIn("--market-data-root /data/market_data/fal", remote)
                self.assertIn("--catalog-root /data/monte-catalog/fal", remote)
                self.assertIn("--colo fal", remote)
                self.assertIn("--signal-sampling-binary target/release/signal_sampling", remote)
                self.assertIn("--instrument CRYSTAL.MONUSDC", remote)
                self.assertIn("--format csv", remote)
                if script == "hourly_volume":
                    self.assertIn("--volume-decimals 0", remote)
                elif script == "hourly_spread":
                    self.assertIn("--lot-size 10000", remote)
                    self.assertIn("--sample-interval-ms 60000", remote)
                    self.assertIn("--spread-decimals 8", remote)
                else:
                    self.assertNotIn("--keep-going", remote)
                    self.assertNotIn("--jobs", remote)
                    self.assertNotIn("--warmup-seconds", remote)

    def test_market_stats_forwards_keep_going_jobs_and_warmup(self) -> None:
        args = hourly_market_stats.arg_parser().parse_args(
            [*BASE_ARGS, "--keep-going", "--jobs", "2", "--warmup-seconds", "60"]
        )
        command = hourly_market_stats.remote_hourly_market_stats_command(args, DAY)
        wrapped = shlex.split(command[-1])
        self.assertEqual(wrapped[:-1], ["sudo", "-u", "monte", "-H", "sh", "-c"])
        self.assertIn("--keep-going", wrapped[-1])
        self.assertIn("--jobs 2", wrapped[-1])
        self.assertIn("--warmup-seconds 60", wrapped[-1])

    def test_remote_service_user_and_fetch_config(self) -> None:
        for script, parser, build in COMMANDS:
            argv = [*BASE_ARGS, "--remote-service-user"]
            for user in ("root", "", "#0"):
                with self.subTest(script=script, user=user):
                    args = parser().parse_args([*argv, user])
                    with self.assertRaises(ValueError):
                        build(args, DAY)

            with self.subTest(script=script, user="trading"):
                args = parser().parse_args([*argv, "trading", "--fetch"])
                wrapped = shlex.split(build(args, DAY)[-1])
                self.assertEqual(wrapped[:-1], ["sudo", "-u", "trading", "-H", "sh", "-c"])
                self.assertIn("RCLONE_CONFIG=/etc/monte/rclone.conf PYTHONPATH=src", wrapped[-1])
