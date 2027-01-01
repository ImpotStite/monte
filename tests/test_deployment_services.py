from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.deployment import direct_waker
from monte.deployment.market_stats_job import hourly_market_stats_script
from monte.deployment.recorded_instruments import NATIVE_ID_RECORDERS
from monte.market_data.colo import read_colos
from monte.deployment.services import (
    colo_errors,
    CATEGORY_RECORDERS,
    DATABENTO_DATASETS,
    DATABENTO_SUBSCRIPTIONS,
    DeploymentConfig,
    env_example,
    generate_deployment,
    main,
    recorder_unit,
    validate_deployment,
    viewer_unit,
)



# The MON/USDC 0.05% Uniswap v4 pool on Monad: its ID and the key it hashes
# from.
UNIV4_MON_USDC = {
    "chain_id": 143,
    "pool_id": "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954",
    "currency0": "0x0000000000000000000000000000000000000000",
    "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
    "fee": 500,
    "tick_spacing": 10,
    "hooks": "0x0000000000000000000000000000000000000000",
}

class DeploymentServicesTests(unittest.TestCase):
    def test_generate_deployment_bundle(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "user": "monte",
                "group": "monte",
                "market_data_root": "/data/market_data",
                "catalog_root": "/data/catalog",
                "rclone_remote": "hetzner:your-bucket-name",
                "rclone_config_path": "/etc/monte/rclone.conf",
                "market_stats_job": {
                    "enabled": True,
                    "output_root": "/data/hourly-stats",
                    "on_calendar": "*-*-* 02:30:00 UTC",
                    "instruments": ["KURU1.MONUSDC", "CRYSTAL.MONUSDC"],
                    "fetch": True,
                    "refresh_manifest": True,
                    "database_upload": True,
                    "database_url_env": "MARKET_STATS_DATABASE_URL",
                    "database_table": "analytics.hourly_market_stats",
                    "psql_bin": "/usr/bin/psql",
                },
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                        "extra_env": {"RUN_SECONDS": "60"},
                    }
                ],
            }
        )
        with TemporaryDirectory() as tmp:
            written = generate_deployment(config, tmp)
            root = Path(tmp)

            self.assertIn(root / "systemd" / "monte-recorder-coinbase.service", written)
            unit = (root / "systemd" / "monte-recorder-coinbase.service").read_text(
                encoding="utf-8"
            )
            self.assertIn("ExecStart=/srv/monte/target/release/recorder coinbase\n", unit)
            self.assertIn("\nUMask=0077\n", unit)
            self.assertNotIn("MARKET_DATA_CONFIG", unit)
            self.assertIn("Environment=MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool", unit)
            self.assertIn("Environment=RUN_SECONDS=60", unit)
            # Recorders are on the market-data path with strategies and NATS;
            # background jobs yield.
            self.assertIn("\nCPUWeight=1000\n", unit)
            for background in (
                "monte-spool-ingest.service",
                "monte-catalog-upload.service",
                "monte-manifest-export.service",
            ):
                self.assertIn(
                    "\nCPUWeight=20\n",
                    (root / "systemd" / background).read_text(encoding="utf-8"),
                    background,
                )
            # Strategy units are written by hand, so a prefix drop-in weights
            # every one of them; NATS and SSH sessions get their own.
            for dropin, contents in (
                ("monte-strategy-.service.d", "[Service]\nCPUWeight=1000\n"),
                ("nats-server.service.d", "[Service]\nCPUWeight=1000\n"),
                ("user.slice.d", "[Slice]\nCPUWeight=20\n"),
            ):
                path = root / "systemd" / dropin / "cpu-weight.conf"
                self.assertIn(path, written)
                self.assertEqual(path.read_text(encoding="utf-8"), contents)

            tmpfiles = root / "etc" / "tmpfiles.d" / "monte-wallets.conf"
            self.assertIn(tmpfiles, written)
            self.assertEqual(
                tmpfiles.read_text(encoding="utf-8"),
                "d /run/monte-wallets 0700 monte monte -\n",
            )
            for bad_field, bad_val in (
                ("user", ""),
                ("user", "-"),
                ("user", "monte\nL /etc/shadow"),
                ("group", "monte wheel"),
            ):
                bad_config = DeploymentConfig.from_dict(
                    {"repo_path": "/srv/monte", "colo": "fal", bad_field: bad_val}
                )
                with self.assertRaises(ValueError):
                    generate_deployment(bad_config, Path(tmp) / f"bad-{bad_field}")

            upload_script = (root / "bin" / "monte-catalog-upload.sh").read_text(
                encoding="utf-8"
            )
            self.assertIn("scripts/market_data/catalog.py build", upload_script)
            self.assertNotIn("ingest-spool", upload_script)
            upload_db_branch = upload_script.split("\nelse\n", 1)[0]
            self.assertIn("scripts/market_data/sync.py upload-db", upload_db_branch)
            self.assertIn('--market-data-root "$MARKET_DATA_ROOT"', upload_db_branch)
            self.assertIn("--verify-local-sha256", upload_db_branch)
            self.assertIn("scripts/market_data/sync.py upload", upload_script)
            self.assertIn("REMOTE=hetzner:your-bucket-name", upload_script)
            self.assertIn("--closed-only", upload_script)
            self.assertIn("--manifest-first", upload_script)
            self.assertIn("MARKET_DATA_SEGMENTS_DATABASE_URL", upload_script)
            # The host records into, and uploads from, its colo's tree and prefix.
            self.assertIn("\nMARKET_DATA_ROOT=/data/market_data/fal\n", upload_script)
            self.assertIn("\nCATALOG_ROOT=/data/catalog/fal\n", upload_script)
            self.assertEqual(upload_script.count("--colo fal"), 2)
            self.assertNotIn("prefix", upload_script)
            ingest_script = (root / "bin" / "monte-spool-ingest.sh").read_text()
            self.assertIn("SEGMENT_SPOOL_ROOT=/data/monte-segment-spool", ingest_script)
            self.assertIn("scripts/market_data/metadata_db.py ingest-spool", ingest_script)
            self.assertIn("flock -n 9", ingest_script)
            self.assertIn("--colo fal", ingest_script)
            self.assertNotIn("sync.py", ingest_script)
            ingest_service = (root / "systemd" / "monte-spool-ingest.service").read_text()
            self.assertIn("Type=oneshot", ingest_service)
            self.assertNotIn("catalog-upload", ingest_service)
            ingest_timer = (root / "systemd" / "monte-spool-ingest.timer").read_text()
            self.assertIn("OnUnitInactiveSec=1min", ingest_timer)
            self.assertIn("AccuracySec=5s", ingest_timer)

            upload_service = (
                root / "systemd" / "monte-catalog-upload.service"
            ).read_text(encoding="utf-8")
            self.assertIn("TimeoutStartSec=6h", upload_service)

            timer = (root / "systemd" / "monte-catalog-upload.timer").read_text(
                encoding="utf-8"
            )
            self.assertIn("OnUnitActiveSec=5min", timer)

            manifest_script = (root / "bin" / "monte-manifest-export.sh").read_text(
                encoding="utf-8"
            )
            self.assertIn("scripts/market_data/metadata_db.py export-manifests", manifest_script)
            self.assertIn("scripts/market_data/sync.py upload-manifests", manifest_script)
            self.assertIn("DAYS=(--updated-days 7)", manifest_script)
            self.assertIn('DAYS=(--date "$MONTE_MANIFEST_DATE")', manifest_script)
            self.assertEqual(manifest_script.count("--colo fal"), 2)
            self.assertNotIn("prefix", manifest_script)
            manifest_timer = (
                root / "systemd" / "monte-manifest-export.timer"
            ).read_text(encoding="utf-8")
            self.assertIn("OnCalendar=*-*-* 00:45:00 UTC", manifest_timer)
            self.assertIn("Persistent=true", manifest_timer)

            stats_script = (root / "bin" / "monte-hourly-market-stats.sh").read_text(
                encoding="utf-8"
            )
            self.assertIn("DATE=\"${MONTE_STATS_DATE:-$(date -u -d yesterday +%F)}\"", stats_script)
            self.assertIn("OUTPUT_ROOT=/data/hourly-stats", stats_script)
            self.assertIn("REMOTE=hetzner:your-bucket-name", stats_script)
            self.assertIn("scripts/market_data/hourly_market_stats.py", stats_script)
            self.assertIn("--remote \"$REMOTE\"", stats_script)
            self.assertIn("--fetch", stats_script)
            self.assertIn("--refresh-manifest", stats_script)
            self.assertIn("--instrument KURU1.MONUSDC", stats_script)
            self.assertIn("--instrument CRYSTAL.MONUSDC", stats_script)
            self.assertIn("scripts/market_data/hourly_market_stats_db.py upsert", stats_script)
            self.assertIn("--database-url-env MARKET_STATS_DATABASE_URL", stats_script)
            self.assertIn("--table-name analytics.hourly_market_stats", stats_script)
            self.assertIn("--psql-bin /usr/bin/psql", stats_script)
            self.assertIn("--keep-going", stats_script)
            # Waits for, lists, and replays fal's segments only.
            self.assertEqual(stats_script.count("--colo fal"), 3)
            # A fetching job lists the day's uploaded segments from the index
            # into its scratch catalog, explicit instruments or not.
            self.assertNotIn("--status closed_local", stats_script)
            self.assertIn('--catalog-root "$CATALOG_ROOT"', stats_script)
            self.assertIn('CATALOG_ROOT="$SCRATCH_ROOT/catalog"', stats_script)

            stats_service = (
                root / "systemd" / "monte-hourly-market-stats.service"
            ).read_text(encoding="utf-8")
            self.assertIn(
                "ExecStart=/opt/monte/bin/monte-hourly-market-stats.sh",
                stats_service,
            )
            stats_timer = (
                root / "systemd" / "monte-hourly-market-stats.timer"
            ).read_text(encoding="utf-8")
            self.assertIn("OnCalendar=*-*-* 02:30:00 UTC", stats_timer)
            self.assertIn("Persistent=true", stats_timer)

            env = (root / "etc" / "monte.env.example").read_text(encoding="utf-8")
            self.assertIn("MARKET_DATA_ROOT=/data/market_data/fal\n", env)
            self.assertIn("MARKET_DATA_NATS_URL=nats://127.0.0.1:4222", env)
            self.assertIn("MONTE_RCLONE_REMOTE=hetzner:your-bucket-name", env)
            self.assertIn("MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool", env)
            self.assertIn("RCLONE_CONFIG=/etc/monte/rclone.conf", env)
            self.assertIn("MARKET_DATA_SEGMENTS_DATABASE_URL", env)
            self.assertIn("MARKET_STATS_DATABASE_URL", env)
            self.assertIn("MONTE_STATS_DATE", env)
            self.assertIn("MONTE_MANIFEST_DATE", env)

            readme = (root / "README.md").read_text(encoding="utf-8")
            self.assertIn(
                "sudo install -m 0600 -o root -g root etc/monte.env.example /etc/monte/monte.env",
                readme,
            )
            self.assertNotIn("sudo cp etc/monte.env.example", readme)

    def test_cli_generate_outputs_written_paths(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "deployment.json"
            output_dir = root / "bundle"
            config_path.write_text(
                json.dumps(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "okx",
                                "binary": "okx_recorder",
                                "instruments": [{"inst_id": "MON-USDT"}],
                                "extra_env": {"OKX_CATEGORY": "spot"},
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(["generate", "--config", str(config_path), "--output-dir", str(output_dir)])

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertTrue(any(path.endswith("monte-recorder-okx.service") for path in payload["written"]))
            self.assertTrue((output_dir / "README.md").exists())

    def test_config_requires_a_colo_name(self) -> None:
        for colo in (None, "", "f", "NYC", "1ny", "ny-c", "fal/x", "a" * 17):
            data = {"repo_path": "/srv/monte"} | ({} if colo is None else {"colo": colo})
            with self.subTest(colo=colo), self.assertRaisesRegex(ValueError, "colo must be"):
                DeploymentConfig.from_dict(data)

    def test_an_installation_names_its_own_colos(self) -> None:
        for colo in ("nyc", "fra2", "singapore"):
            with self.subTest(colo=colo):
                config = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": colo})
                self.assertEqual(config.colo, colo)

    def test_config_refuses_prefixes_now_derived_from_the_colo(self) -> None:
        for key in ("data_prefix", "catalog_prefix"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, f"{key} is derived from colo"):
                DeploymentConfig.from_dict(
                    {"repo_path": "/srv/monte", "colo": "fal", key: "market-data/v1"}
                )

    def test_config_resolves_its_colos_trees_and_prefixes(self) -> None:
        config = DeploymentConfig.from_dict(
            {"repo_path": "/srv/monte", "colo": "tok", "market_data_root": "/mnt/md"}
        )
        self.assertEqual(config.market_data_root, "/mnt/md/tok")
        self.assertEqual(config.catalog_root, "/data/monte-catalog/tok")
        self.assertEqual(config.data_prefix, "tok/market-data/v1")
        self.assertEqual(config.catalog_prefix, "tok/catalog/v1")

    def test_stats_job_reads_the_hosts_colo_unless_it_names_one(self) -> None:
        def script(**job: object) -> str:
            config = DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte",
                    "colo": "tok",
                    "rclone_remote": "hetzner:bucket",
                    "market_stats_job": {"enabled": True, **job},
                }
            )
            self.assertEqual(validate_deployment(config, repo_root="."), [])
            return hourly_market_stats_script(config)

        self.assertIn("--colo tok", script())
        self.assertNotIn("--colo fal", script())
        # A fetching job may read another colo than the host records.
        fetching = script(fetch=True, colo="fal")
        self.assertIn("--colo fal", fetching)
        self.assertNotIn("--colo tok", fetching)

    def test_stats_job_replaying_local_files_reads_only_the_hosts_colo(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "tok",
                "market_stats_job": {"enabled": True, "colo": "fal"},
            }
        )
        errors = validate_deployment(config, repo_root=".")
        self.assertTrue(
            any("needs fetch to read another colo" in error for error in errors), errors
        )

    def test_stats_job_refuses_an_invalid_colo_name(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "rclone_remote": "hetzner:bucket",
                "market_stats_job": {"enabled": True, "fetch": True, "colo": "NYC"},
            }
        )
        errors = validate_deployment(config, repo_root=".")
        self.assertTrue(any(error.startswith("market_stats_job.colo:") for error in errors), errors)

    def test_validate_deployment_accepts_checked_in_writer_configs(self) -> None:
        config = DeploymentConfig.from_file("control-repo-example/deploy/hosts/fal0/production-services.json")

        errors = validate_deployment(config, repo_root=".")

        self.assertEqual(errors, [])

    def test_config_rejects_the_renamed_capture_services_key(self) -> None:
        with self.assertRaisesRegex(ValueError, "capture_services was renamed to recorders"):
            DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal", "capture_services": []})

    def test_config_rejects_recorder_binaries_by_their_old_names(self) -> None:
        for old, new in (
            ("coinbase_market_data_writer", "coinbase_recorder"),
            ("kuru_historical_market_data_writer", "kuru_recorder"),
        ):
            with self.assertRaisesRegex(ValueError, f"{old} was renamed to {new}"):
                DeploymentConfig.from_dict(
                    {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{"name": "x", "binary": old}]}
                )

    def test_config_requires_one_category_per_spot_and_perp_recorder(self) -> None:
        for extra_env in (None, {}, {"BYBIT_CATEGORY": "linear"}):
            with self.assertRaisesRegex(ValueError, "set extra_env.BYBIT_CATEGORY to spot or perp"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {"name": "bybit", "binary": "bybit_recorder", "extra_env": extra_env}
                        ],
                    }
                )

    def test_config_requires_each_databento_recorder_to_name_its_dataset(self) -> None:
        # The binary defaults to EQUS.MINI, but a unit that forgot its dataset
        # beside another would fail only at start, on the other's lock.
        for extra_env in (None, {}, {"DATABENTO_DATASET": "GLBX.MDP3"}):
            with self.assertRaisesRegex(
                ValueError, "set extra_env.DATABENTO_DATASET to EQUS.MINI or XNAS.BASIC"
            ):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "databento",
                                "binary": "databento_recorder",
                                "instruments": [{"raw_symbol": "SPY"}],
                                "extra_env": extra_env,
                            }
                        ],
                    }
                )

    def test_databento_datasets_match_the_recorders(self) -> None:
        source = Path("crates/venues/src/databento.rs").read_text(encoding="utf-8")
        datasets = source.split("pub const DATASETS: &[Dataset] = &[", 1)[1].split("\n];", 1)[0]
        schema_names = {
            "Mbp1": "mbp-1",
            "Cmbp1": "cmbp-1",
            "Mbp10": "mbp-10",
            "Mbo": "mbo",
        }
        names = re.findall(r'^\s*name: "([^"]+)",$', datasets, re.MULTILINE)
        schemas = [
            schema_names[s]
            for s in re.findall(r"^\s*book_schema: BookSchema::(\w+),$", datasets, re.MULTILINE)
        ]
        self.assertEqual(tuple(zip(names, schemas, strict=True)), DATABENTO_SUBSCRIPTIONS)
        self.assertEqual(tuple(dict.fromkeys(names)), DATABENTO_DATASETS)

    def test_validate_rejects_two_units_recording_one_category(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": name,
                        "binary": "binance_recorder",
                        "instruments": [{"category": "perp", "symbol": "BTCUSDT"}],
                        "extra_env": {"BINANCE_CATEGORY": "perp"},
                    }
                    for name in ("binance-perp", "binance-usdm")
                ],
            }
        )

        errors = validate_deployment(config, repo_root=".")

        self.assertIn("binance-usdm and binance-perp both record binance_recorder perp", errors)

    def test_validate_rejects_two_units_recording_one_databento_dataset(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": name,
                        "binary": "databento_recorder",
                        "instruments": [{"raw_symbol": "SPY"}],
                        "extra_env": {"DATABENTO_DATASET": "EQUS.MINI"},
                    }
                    for name in ("databento", "databento-equsm")
                ],
            }
        )

        errors = validate_deployment(config, repo_root=".")

        self.assertIn(
            "databento-equsm and databento both record databento_recorder EQUS.MINI:mbp-1", errors
        )

    def test_validate_allows_depth_datasets_mbp10_and_mbo_together(self) -> None:
        for dataset, mbp10_name, mbo_name in (
            ("XNAS.ITCH", "databento-xnasi", "databento-xnasmbo"),
            ("ARCX.PILLAR", "databento-arcxp", "databento-arcxmbo"),
            ("BATS.PITCH", "databento-batsp", "databento-batsmbo"),
            ("XNYS.PILLAR", "databento-xnysp", "databento-xnysmbo"),
            ("EDGX.PITCH", "databento-edgxp", "databento-edgxmbo"),
        ):
            with self.subTest(dataset=dataset):
                config = DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": mbp10_name,
                                "binary": "databento_recorder",
                                "instruments": [{"raw_symbol": "SPY"}],
                                "extra_env": {
                                    "DATABENTO_DATASET": dataset,
                                    "DATABENTO_SCHEMA": "mbp-10",
                                },
                            },
                            {
                                "name": mbo_name,
                                "binary": "databento_recorder",
                                "instruments": [{"raw_symbol": "SPY"}],
                                "extra_env": {
                                    "DATABENTO_DATASET": dataset,
                                    "DATABENTO_SCHEMA": "mbo",
                                },
                            },
                        ],
                    }
                )

                errors = validate_deployment(config, repo_root=".")
                self.assertEqual([e for e in errors if "both record" in e], [])

                # Implicit (omitted) and explicit mbp-10 collide.
                dup_config = DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": f"{mbp10_name}-default",
                                "binary": "databento_recorder",
                                "instruments": [{"raw_symbol": "SPY"}],
                                "extra_env": {"DATABENTO_DATASET": dataset},
                            },
                            {
                                "name": f"{mbp10_name}-explicit",
                                "binary": "databento_recorder",
                                "instruments": [{"raw_symbol": "SPY"}],
                                "extra_env": {
                                    "DATABENTO_DATASET": dataset,
                                    "DATABENTO_SCHEMA": "mbp10",
                                },
                            },
                        ],
                    }
                )
                dup_errors = validate_deployment(dup_config, repo_root=".")
                self.assertIn(
                    f"{mbp10_name}-explicit and {mbp10_name}-default both record "
                    f"databento_recorder {dataset}:mbp-10",
                    dup_errors,
                )

        # IEXG.TOPS defaults to mbp-1, collides implicit vs explicit mbp1, and rejects mbo/mbp-10.
        iex_dup_config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": "databento-iexgt-default",
                        "binary": "databento_recorder",
                        "instruments": [{"raw_symbol": "SPY"}],
                        "extra_env": {"DATABENTO_DATASET": "IEXG.TOPS"},
                    },
                    {
                        "name": "databento-iexgt-explicit",
                        "binary": "databento_recorder",
                        "instruments": [{"raw_symbol": "SPY"}],
                        "extra_env": {"DATABENTO_DATASET": "IEXG.TOPS", "DATABENTO_SCHEMA": "mbp1"},
                    },
                ],
            }
        )
        iex_dup_errors = validate_deployment(iex_dup_config, repo_root=".")
        self.assertIn(
            "databento-iexgt-explicit and databento-iexgt-default both record "
            "databento_recorder IEXG.TOPS:mbp-1",
            iex_dup_errors,
        )

        # Unsupported DATABENTO_SCHEMA for a dataset is rejected.
        for dataset, bad_schema in (
            ("EQUS.MINI", "mbo"),
            ("IEXG.TOPS", "mbo"),
            ("IEXG.TOPS", "mbp-10"),
        ):
            with self.subTest(dataset=dataset, bad_schema=bad_schema):
                with self.assertRaisesRegex(ValueError, f"not supported for {dataset}"):
                    DeploymentConfig.from_dict(
                        {
                            "repo_path": "/srv/monte", "colo": "fal",
                            "recorders": [
                                {
                                    "name": "databento-bad-schema",
                                    "binary": "databento_recorder",
                                    "instruments": [{"raw_symbol": "SPY"}],
                                    "extra_env": {
                                        "DATABENTO_DATASET": dataset,
                                        "DATABENTO_SCHEMA": bad_schema,
                                    },
                                }
                            ],
                        }
                    )

    def test_config_requires_each_recorder_to_list_its_instruments(self) -> None:
        recorder = {"name": "coinbase", "binary": "coinbase_recorder"}
        for instruments in (
            None,
            [],
            "all",
            ["all"],
            [{"product_id": "MON-USD"}, {"product_id": "MON-USD"}],
            ["COINBASE.MONUSD"],
            [{"product_id": " MON-USD"}],
            [{"product_id": "MON-USD", "symbol": "MONUSD"}],
            [{"coin": "MON"}],
        ):
            entry = dict(recorder) if instruments is None else {**recorder, "instruments": instruments}
            with self.assertRaisesRegex(ValueError, "recorder coinbase: .*instrument"):
                DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal", "recorders": [entry]})

    def test_hyperliquid_lists_coins_not_instrument_ids(self) -> None:
        recorder = {"name": "hyperliquid", "binary": "hyperliquid_recorder"}
        for instruments in (
            ["HYPERLIQUID.MONUSDCP"],
            [{"coin": ""}],
            [{"coin": "MON", "symbol": "MONUSDCP"}],
            [{"coin": "MON"}, {"coin": "MON"}],
        ):
            with self.assertRaisesRegex(ValueError, "recorder hyperliquid: .*instrument"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [{**recorder, "instruments": instruments}],
                    }
                )
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{**recorder, "instruments": [{"coin": "xyz:ANT"}, {"coin": "@107"}]}],
            }
        )
        self.assertEqual(validate_deployment(config, repo_root="."), [])
        with TemporaryDirectory() as tmp:
            generate_deployment(config, tmp)
            self.assertEqual(
                json.loads(
                    (Path(tmp) / "etc" / "recorded-instruments" / "hyperliquid.json").read_text(
                        encoding="utf-8"
                    )
                ),
                {"instruments": [{"coin": "xyz:ANT"}, {"coin": "@107"}]},
            )

    def test_stream_capped_venues_limit_markets_per_connection(self) -> None:
        def validate(venue, count):
            field = "market" if venue == "arcus" else "symbol"
            config = DeploymentConfig.from_dict({
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{
                    "name": venue, "binary": f"{venue}_recorder",
                    "instruments": [{field: f"TEST{i}"} for i in range(count)],
                }],
            })
            return validate_deployment(config, repo_root=".")

        for venue, limit in (("arcus", 33), ("aster", 100), ("bullet", 500), ("gum", 100)):
            with self.subTest(venue=venue):
                self.assertEqual(validate(venue, limit), [])
                self.assertIn(f"{limit} markets", " ".join(validate(venue, limit + 1)))

    def test_gum_markets_must_share_one_unit(self) -> None:
        config = DeploymentConfig.from_dict({
            "repo_path": "/srv/monte", "colo": "fal",
            "recorders": [
                {"name": f"gum-{symbol.lower()}", "binary": "gum_recorder",
                 "instruments": [{"symbol": symbol}]}
                for symbol in ("BTC", "ETH")
            ],
        })
        errors = validate_deployment(config, repo_root=".")
        self.assertEqual(
            errors,
            ["gum-btc and gum-eth both record GUM. Combine their instruments in one unit."],
        )

    def test_resolving_recorders_take_their_venues_native_ids(self) -> None:
        for binary, valid, invalid in (
            ("cdc_recorder", {"instrument_name": "BTC_USD"}, {"instrument_name": ""}),
            ("coinbase_recorder", {"product_id": "MON-USD"}, {"product_id": 1}),
            ("kraken_recorder", {"pair": "BTC/USD"}, {"pair": ""}),
            ("kraken_futures_recorder", {"pair": "PF_XBTUSD"}, {"pair": ""}),
            ("polymarket_recorder", {"token_id": "6356300951"}, {"token_id": ""}),
            ("upbit_recorder", {"market": "KRW-BTC"}, {"market": ""}),
            ("edgex_recorder", {"contract_id": "30000001"}, {"contract_id": ""}),
            ("extended_recorder", {"market": "BTC-USD"}, {"market": ""}),
            ("ondo_recorder", {"market": "BTC-USD.P"}, {"market": ""}),
            ("aster_recorder", {"symbol": "BTCUSDT"}, {"symbol": ""}),
            ("arcus_recorder", {"market": "BTC-USD"}, {"market": ""}),
            ("bullet_recorder", {"symbol": "BTC-USD"}, {"symbol": ""}),
            ("gum_recorder", {"symbol": "BTC"}, {"symbol": ""}),
            ("bulk_recorder", {"symbol": "BTC-USD"}, {"symbol": ""}),
            ("qfex_recorder", {"symbol": "AAPL-USD"}, {"symbol": ""}),
            ("phoenix_recorder", {"symbol": "SOL"}, {"symbol": ""}),
            ("kalshi_recorder", {"category": "event", "ticker": "KXBTC-26DEC31-T100000"}, {"category": "event", "ticker": ""}),
            ("lighter_recorder", {"market_index": 91}, {"market_index": "91"}),
            ("databento_recorder", {"raw_symbol": "SPY"}, {"symbol": "SPY"}),
            ("hellotrade_recorder", {"native_id": "BTC"}, {"native_id": "BTC "}),
            ("pyth_recorder", {"pyth_lazer_id": 346}, {"pyth_lazer_id": "346"}),
        ):
            entry = {"name": "unit", "binary": binary}
            if binary == "databento_recorder":
                entry["extra_env"] = {"DATABENTO_DATASET": "EQUS.MINI"}
            elif binary == "kalshi_recorder":
                entry["extra_env"] = {"KALSHI_CATEGORY": "event"}
            config = DeploymentConfig.from_dict(
                {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**entry, "instruments": [valid]}]}
            )
            self.assertEqual(config.recorders[0].instruments, (valid,))
            for instruments in ([invalid], [True] if binary == "lighter_recorder" else ["X.Y"]):
                with self.subTest(binary=binary, instruments=instruments):
                    with self.assertRaisesRegex(ValueError, "recorder unit: .*instrument"):
                        DeploymentConfig.from_dict(
                            {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**entry, "instruments": instruments}]}
                        )
        with self.assertRaisesRegex(ValueError, "recorder unit: .*instrument"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [
                        {"name": "unit", "binary": "lighter_recorder", "instruments": [{"market_index": True}]}
                    ],
                }
            )
    def test_a_phoenix_entry_may_pin_a_u32_asset_id(self) -> None:
        def recorder(instrument: dict) -> dict:
            return {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{"name": "unit", "binary": "phoenix_recorder", "instruments": [instrument]}],
            }

        for asset_id in (0, 7, 2**32 - 1):
            entry = {"symbol": "SNDK", "asset_id": asset_id}
            self.assertEqual(DeploymentConfig.from_dict(recorder(entry)).recorders[0].instruments, (entry,))
        for asset_id in (-1, 2**32, True, "7", 7.0):
            with self.subTest(asset_id=asset_id):
                with self.assertRaisesRegex(ValueError, "recorder unit: .*instrument"):
                    DeploymentConfig.from_dict(recorder({"symbol": "SNDK", "asset_id": asset_id}))

    def test_onchain_recorders_list_market_addresses_or_ids(self) -> None:
        for binary, good, bad in (
            ("kuru_recorder", {"market_address": "0x065c"}, {"address": "0x065c"}),
            ("kuru2_recorder", {"market_address": "0xc9de"}, {"market_id": 1}),
            ("crystal_recorder", {"market_address": "0x39fa"}, {"market_address": ""}),
            ("univ3_recorder", {"chain_id": 143, "pool_address": "0x659b"}, {"pool_address": "0x659b"}),
            ("slipstream_recorder", {"chain_id": 99901, "pool_address": "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7"}, {"pool_address": "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7"}),
            ("univ4_recorder", UNIV4_MON_USDC, {**UNIV4_MON_USDC, "chain_id": "143"}),
        ):
            recorder = {"name": "chain", "binary": binary}
            for instruments in (["CHAIN.MONUSDC"], [bad], [good, good], [{**good, "symbol": "X"}]):
                with self.assertRaisesRegex(ValueError, "recorder chain: .*instrument"):
                    DeploymentConfig.from_dict(
                        {
                            "repo_path": "/srv/monte", "colo": "fal",
                            "recorders": [{**recorder, "instruments": instruments}],
                        }
                    )
            config = DeploymentConfig.from_dict(
                {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**recorder, "instruments": [good]}]}
            )
            self.assertEqual(validate_deployment(config, repo_root="."), [], binary)

    def test_a_pool_recorder_lists_one_chain(self) -> None:
        instruments = [UNIV4_MON_USDC, {**UNIV4_MON_USDC, "chain_id": 1}]
        with self.assertRaisesRegex(ValueError, "one recorder records one chain"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [{"name": "univ4", "binary": "univ4_recorder", "instruments": instruments}],
                }
            )

    def test_a_univ4_pool_key_must_hash_to_its_pool_id(self) -> None:
        # The recorder refuses such a key at startup; validation refuses it
        # before a deploy.
        for wrong in ({**UNIV4_MON_USDC, "fee": 3000}, {**UNIV4_MON_USDC, "hooks": "0x1"}):
            with self.assertRaisesRegex(ValueError, "recorder univ4: .*(hashes to|invalid pool key)"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [{"name": "univ4", "binary": "univ4_recorder", "instruments": [wrong]}],
                    }
                )

    def test_univ4_expected_instrument_validation(self) -> None:
        valid = {**UNIV4_MON_USDC, "expected_instrument": "UNIV4.143.MONUSDC_500"}
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{"name": "univ4", "binary": "univ4_recorder", "instruments": [valid]}],
            }
        )
        self.assertEqual(config.recorders[0].instruments, (valid,))
        for bad in ("", " UNIV4.143.MONUSDC_500", 123):
            with self.assertRaisesRegex(ValueError, "recorder univ4: invalid instrument"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "univ4",
                                "binary": "univ4_recorder",
                                "instruments": [{**UNIV4_MON_USDC, "expected_instrument": bad}],
                            }
                        ],
                    }
                )
        # Other recorders do not accept expected_instrument.
        with self.assertRaisesRegex(ValueError, "recorder kuru2: invalid instrument"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [
                        {
                            "name": "kuru2",
                            "binary": "kuru2_recorder",
                            "instruments": [
                                {"market_address": "0xc9de", "expected_instrument": "KURU2.MONUSDC"}
                            ],
                        }
                    ],
                }
            )

    def test_univ3_and_univ4_optional_override_validation(self) -> None:
        univ3_pool = {"chain_id": 999, "pool_address": "0x659bd0bc4167ba25c62e05656f78043e7ed4a9da"}
        valid_v3 = {
            **univ3_pool,
            "factory_address": "0x1111111111111111111111111111111111111111",
            "expected_instrument": "UNIV3.999.HYPEUSDC_500",
        }
        v3_cfg = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{"name": "univ3", "binary": "univ3_recorder", "instruments": [valid_v3]}],
            }
        )
        self.assertEqual(v3_cfg.recorders[0].instruments, (valid_v3,))

        for bad_entry in (
            {**univ3_pool, "pool_manager_address": "0x1111111111111111111111111111111111111111"},
            {**univ3_pool, "factory_address": ""},
            {**univ3_pool, "factory_address": " 0x1111"},
            {**univ3_pool, "factory_address": 123},
            {**univ3_pool, "expected_instrument": ""},
            {**univ3_pool, "expected_instrument": " UNIV3.999.HYPEUSDC_500"},
            {**univ3_pool, "expected_instrument": 123},
        ):
            with self.assertRaisesRegex(
                ValueError,
                r'recorder univ3: invalid instrument .*"comment", "expected_instrument", "factory_address"',
            ):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {"name": "univ3", "binary": "univ3_recorder", "instruments": [bad_entry]}
                        ],
                    }
                )

        valid_v4 = {
            **UNIV4_MON_USDC,
            "pool_manager_address": "0x2222222222222222222222222222222222222222",
        }
        v4_cfg = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{"name": "univ4", "binary": "univ4_recorder", "instruments": [valid_v4]}],
            }
        )
        self.assertEqual(v4_cfg.recorders[0].instruments, (valid_v4,))

        for bad_entry in (
            {**UNIV4_MON_USDC, "factory_address": "0x2222222222222222222222222222222222222222"},
            {**UNIV4_MON_USDC, "pool_manager_address": ""},
            {**UNIV4_MON_USDC, "pool_manager_address": " 0x2222"},
            {**UNIV4_MON_USDC, "pool_manager_address": 123},
        ):
            with self.assertRaisesRegex(
                ValueError,
                r'recorder univ4: invalid instrument .*"comment", "expected_instrument", "pool_manager_address"',
            ):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {"name": "univ4", "binary": "univ4_recorder", "instruments": [bad_entry]}
                        ],
                    }
                )

    def test_slipstream_recorder_validation(self) -> None:
        elysium_pool = {
            "chain_id": 99901,
            "pool_address": "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7",
        }
        base_pool = {
            "chain_id": 8453,
            "pool_address": "0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59",
        }
        valid = {
            **base_pool,
            "factory_address": "0xade65c38cd4849adba595a4323a8c7ddfe89716a",
            "expected_instrument": "SLIPSTREAM.8453.ETHUSDC_100",
        }
        cfg = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [{"name": "slipstream", "binary": "slipstream_recorder", "instruments": [valid]}],
            }
        )
        self.assertEqual(cfg.recorders[0].instruments, (valid,))

        for bad_entry in (
            {**elysium_pool, "pool_manager_address": "0x1111111111111111111111111111111111111111"},
            {**elysium_pool, "factory_address": ""},
            {**elysium_pool, "factory_address": " 0x1111"},
            {**elysium_pool, "factory_address": 123},
            {**elysium_pool, "expected_instrument": ""},
            {**elysium_pool, "expected_instrument": " SLIPSTREAM.99901.KNTQHYPE_200"},
            {**elysium_pool, "expected_instrument": 123},
        ):
            with self.assertRaisesRegex(
                ValueError,
                r'recorder slipstream: invalid instrument .*"comment", "expected_instrument", "factory_address"',
            ):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {"name": "slipstream", "binary": "slipstream_recorder", "instruments": [bad_entry]}
                        ],
                    }
                )

        with self.assertRaisesRegex(ValueError, "one recorder records one chain"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [
                        {
                            "name": "slipstream",
                            "binary": "slipstream_recorder",
                            "instruments": [base_pool, elysium_pool],
                        }
                    ],
                }
            )

        for invalid_entry, expected_msg in (
            ({**elysium_pool, "chain_id": 0}, "chain_id must be one of 8453, 99901"),
            (
                {**elysium_pool, "pool_address": "0x0000000000000000000000000000000000000000"},
                "pool_address must not be the zero address",
            ),
            ({**elysium_pool, "pool_address": "0x0"}, "pool_address must be a 0x-prefixed 40-hex EVM address"),
            (
                {**elysium_pool, "factory_address": "0x0000000000000000000000000000000000000000"},
                "factory_address must not be the zero address",
            ),
            (
                {**elysium_pool, "chain_id": 143},
                r"chain_id must be one of 8453, 99901",
            ),
            (
                {**elysium_pool, "chain_id": True},
                r"slipstream_recorder takes ",
            ),
            (
                {**elysium_pool, "pool_address": "0x5ecb"},
                r"pool_address must be a 0x-prefixed 40-hex EVM address",
            ),
            (
                {**elysium_pool, "pool_address": "0X5ecb73050f35d8bd67231512c3bef91ad0b3dcc7"},
                r"pool_address must be a 0x-prefixed 40-hex EVM address",
            ),
            (
                {**elysium_pool, "pool_address": "0x" + "g" * 40},
                r"pool_address must be a 0x-prefixed 40-hex EVM address",
            ),
            (
                {**elysium_pool, "factory_address": "0x1234"},
                r"factory_address must be a 0x-prefixed 40-hex EVM address",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901.KNTQ HYPE_200"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901.KNTQ\tHYPE_200"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200\n"},
                r"slipstream_recorder takes ",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_0"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.99901._200"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "UNIV3.99901.KNTQHYPE_200"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
            (
                {**elysium_pool, "expected_instrument": "SLIPSTREAM.8453.KNTQHYPE_200"},
                r"expected_instrument must match SLIPSTREAM\.99901\.",
            ),
        ):
            with self.assertRaisesRegex(ValueError, f"recorder slipstream: invalid instrument .*{expected_msg}"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "slipstream",
                                "binary": "slipstream_recorder",
                                "instruments": [invalid_entry],
                            }
                        ],
                    }
                )

    def test_pendle_recorder_instruments_validation(self) -> None:
        susde = {
            "chain_id": 143,
            "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b",
        }
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": "pendle-monad",
                        "binary": "pendle_recorder",
                        "instruments": [
                            {
                                **susde,
                                "kind": "both",
                                "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
                                "expected_yt_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
                            }
                        ],
                    }
                ],
            }
        )
        self.assertEqual(len(config.recorders), 1)
        # Separate pt and yt entries for the same market are allowed, but overlap is refused.
        DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": "pendle-split",
                        "binary": "pendle_recorder",
                        "instruments": [
                            {**susde, "kind": "pt", "expected_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                            {**susde, "kind": "yt", "expected_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"},
                        ],
                    }
                ],
            }
        )
        with self.assertRaisesRegex(ValueError, "listed twice"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte",
                    "colo": "fal",
                    "recorders": [
                        {
                            "name": "pendle-dup",
                            "binary": "pendle_recorder",
                            "instruments": [susde, {**susde, "kind": "pt"}],
                        }
                    ],
                }
            )
        # Every supported Pendle EVM chain is accepted in its own per-chain recorder unit.
        for cid, market_addr, pt_exp, yt_exp in (
            (1, "0x643c3a3ba7af0151ad7e1ab5873a32aa197fd0a2", "PENDLE.1.PT_SUSDE_25FEB2027_643C3A", "PENDLE.1.YT_SUSDE_25FEB2027_643C3A"),
            (56, "0x3974b474f33e00fe177b54206726a8d33fc87a57", "PENDLE.56.PT_CLISBNB_15APR2027_3974B4", "PENDLE.56.YT_CLISBNB_15APR2027_3974B4"),
            (196, "0x56d13f02c0b6610c84f0306a074eb00a79de567a", "PENDLE.196.PT_SUSDAT_24JUN2027_56D13F", "PENDLE.196.YT_SUSDAT_24JUN2027_56D13F"),
            (999, "0x697dd29eed8e926205a08400a60d1578154c1a60", "PENDLE.999.PT_KHYPE_25MAR2027_697DD2", "PENDLE.999.YT_KHYPE_25MAR2027_697DD2"),
            (4663, "0xc2b89e6eca583e2c232201ac557e9be58af55f4c", "PENDLE.4663.PT_USDG_25MAR2027_C2B89E", "PENDLE.4663.YT_USDG_25MAR2027_C2B89E"),
            (8453, "0x5ef74e56579561dd9b724eb0ee4de4d386765aec", "PENDLE.8453.PT_REUSD_11MAR2027_5EF74E", "PENDLE.8453.YT_REUSD_11MAR2027_5EF74E"),
            (9745, "0xdb96b529d19ff4a7d711e6e082172c77cfe88ed8", "PENDLE.9745.PT_SUSDE_28JAN2027_DB96B5", "PENDLE.9745.YT_SUSDE_28JAN2027_DB96B5"),
            (42161, "0xf86119a39f8654f38acbbd5488bd83f3f51983c8", "PENDLE.42161.PT_SUSDAI_25FEB2027_F86119", "PENDLE.42161.YT_SUSDAI_25FEB2027_F86119"),
        ):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte",
                    "colo": "fal",
                    "recorders": [
                        {
                            "name": f"pendle-{cid}",
                            "binary": "pendle_recorder",
                            "instruments": [
                                {
                                    "chain_id": cid,
                                    "market_address": market_addr,
                                    "kind": "both",
                                    "expected_pt_instrument": pt_exp,
                                    "expected_yt_instrument": yt_exp,
                                }
                            ],
                        }
                    ],
                }
            )
        # Mixing multiple chains in a single on-chain pendle_recorder unit is refused.
        with self.assertRaisesRegex(ValueError, "one recorder records one chain"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte",
                    "colo": "fal",
                    "recorders": [
                        {
                            "name": "pendle-mixed",
                            "binary": "pendle_recorder",
                            "instruments": [
                                susde,
                                {"chain_id": 1, "market_address": "0x643c3a3ba7af0151ad7e1ab5873a32aa197fd0a2"},
                            ],
                        }
                    ],
                }
            )
        for invalid_entry, expected_msg in (
            *(
                (
                    {**susde, "expected_pt_instrument": f"PENDLE.143.PT_{symbol}"},
                    r"expected_pt_instrument must match PENDLE\.143\.PT_",
                )
                for symbol in (
                    "",
                    "_28JAN2027_9BF15C",
                    "SUSDE_28JAN27_9BF15C",
                    "SUSDE_28XYZ2027_9BF15C",
                    "SUSDE_２８JAN2027_9BF15C",
                    "SUSDE_28JAN2027_ABCDEF",
                )
            ),
            ({**susde, "chain_id": 10143}, "chain_id must be one of 1, 56, 143, 196, 999, 4663, 8453, 9745, 42161"),
            ({**susde, "chain_id": 99901}, "chain_id must be one of 1, 56, 143, 196, 999, 4663, 8453, 9745, 42161"),
            (
                {**susde, "chain_id": 56, "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                r"expected_pt_instrument must match PENDLE\.56\.PT_",
            ),
            ({**susde, "kind": "lp"}, "kind must be one of"),
            (
                {**susde, "kind": "both", "expected_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                "expected_pt_instrument",
            ),
            (
                {**susde, "kind": "yt", "expected_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                r"expected_instrument must match PENDLE\.143\.YT_",
            ),
            (
                {**susde, "kind": "pt", "expected_yt_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"},
                r"kind='pt' cannot set expected_yt_instrument",
            ),
            (
                {**susde, "kind": "yt", "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                r"kind='yt' cannot set expected_pt_instrument",
            ),
            (
                {
                    **susde,
                    "kind": "pt",
                    "expected_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
                    "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
                },
                r"specify only one of expected_instrument or expected_pt_instrument",
            ),
            (
                {
                    **susde,
                    "kind": "yt",
                    "expected_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
                    "expected_yt_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
                },
                r"specify only one of expected_instrument or expected_yt_instrument",
            ),
            ({**susde, "market_address": "0x0000000000000000000000000000000000000000"}, "zero address"),
        ):
            with self.assertRaisesRegex(ValueError, expected_msg):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte",
                        "colo": "fal",
                        "recorders": [
                            {
                                "name": "pendle-monad",
                                "binary": "pendle_recorder",
                                "instruments": [invalid_entry],
                            }
                        ],
                    }
                )

    def test_kraken_futures_archive_requires_one_writer(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": name,
                        "binary": "kraken_futures_recorder",
                        "instruments": [{"pair": pair}],
                    }
                    for name, pair in [("btc", "PF_XBTUSD"), ("eth", "PF_ETHUSD")]
                ],
            }
        )
        errors = validate_deployment(config, repo_root=Path(__file__).resolve().parents[1])
        self.assertTrue(any("both record KRAKEN" in error for error in errors), errors)

    def test_pendle_lob_split_sides_share_precision(self) -> None:
        from monte.deployment.recorded_instruments import parse_instruments

        pt = {"chain_id": 143, "market_address": "0x" + "ab" * 20, "kind": "pt"}
        yt = {**pt, "market_address": "0x" + "AB" * 20, "kind": "yt", "precision_decimal": 3}
        self.assertEqual(len(parse_instruments("lob", "pendle_lob_recorder", [pt, yt])), 2)
        with self.assertRaisesRegex(ValueError, "precision_decimal"):
            parse_instruments("lob", "pendle_lob_recorder", [pt, {**yt, "precision_decimal": 1}])

    def test_pendle_lob_recorder_validates_multichain_precision_and_expected(self) -> None:
        susde = {
            "chain_id": 143,
            "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b",
        }
        arb = {
            "chain_id": 42161,
            "market_address": "0xf86119a39f8654f38acbbd5488bd83f3f51983c8",
            "precision_decimal": 2,
            "kind": "pt",
            "expected_instrument": "PENDLELOB.42161.PT_SUSDAI_25JUN2026_F86119",
        }
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": "pendle-lob",
                        "binary": "pendle_lob_recorder",
                        "instruments": [
                            {
                                **susde,
                                "kind": "both",
                                "precision_decimal": 3,
                                "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
                                "expected_yt_instrument": "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
                            },
                            arb,
                            {
                                "chain_id": 56,
                                "market_address": "0x3974b474f33e00fe177b54206726a8d33fc87a57",
                                "expected_pt_instrument": "PENDLELOB.56.PT_CLISBNB_15APR2027_3974B4",
                                "expected_yt_instrument": "PENDLELOB.56.YT_CLISBNB_15APR2027_3974B4",
                            },
                            {
                                "chain_id": 196,
                                "market_address": "0x56d13f02c0b6610c84f0306a074eb00a79de567a",
                                "expected_pt_instrument": "PENDLELOB.196.PT_SUSDAT_24JUN2027_56D13F",
                                "expected_yt_instrument": "PENDLELOB.196.YT_SUSDAT_24JUN2027_56D13F",
                            },
                            {
                                "chain_id": 4663,
                                "market_address": "0xc2b89e6eca583e2c232201ac557e9be58af55f4c",
                                "expected_pt_instrument": "PENDLELOB.4663.PT_USDG_25MAR2027_C2B89E",
                                "expected_yt_instrument": "PENDLELOB.4663.YT_USDG_25MAR2027_C2B89E",
                            },
                            {
                                "chain_id": 9745,
                                "market_address": "0xdb96b529d19ff4a7d711e6e082172c77cfe88ed8",
                                "expected_pt_instrument": "PENDLELOB.9745.PT_SUSDE_28JAN2027_DB96B5",
                                "expected_yt_instrument": "PENDLELOB.9745.YT_SUSDE_28JAN2027_DB96B5",
                            },
                        ],
                    },
                ],
            }
        )
        root = Path(__file__).resolve().parents[1]
        self.assertEqual(validate_deployment(config, repo_root=root), [])
        duplicate = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {"name": "lob-monad", "binary": "pendle_lob_recorder", "instruments": [susde]},
                    {"name": "lob-arb", "binary": "pendle_lob_recorder", "instruments": [arb]},
                ],
            }
        )
        errors = validate_deployment(duplicate, repo_root=root)
        self.assertTrue(any("both record PENDLELOB" in error for error in errors), errors)
        with self.assertRaisesRegex(ValueError, "listed twice"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte",
                    "colo": "fal",
                    "recorders": [
                        {
                            "name": "pendle-lob-dup",
                            "binary": "pendle_lob_recorder",
                            "instruments": [susde, {**susde, "kind": "yt"}],
                        }
                    ],
                }
            )
        # Same market_address on ALL 9 chains simultaneously in ONE pendle_lob_recorder with
        # distinct precision_decimal per chain is valid, and same address across 9 per-chain
        # pendle_recorder units is valid.
        all_9 = (1, 56, 143, 196, 999, 4663, 8453, 9745, 42161)
        shared_addr = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b"
        same_addr_lob = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": "pendle-lob-all9",
                        "binary": "pendle_lob_recorder",
                        "instruments": [
                            {
                                "chain_id": cid,
                                "market_address": ("0x" + shared_addr[2:].upper()) if idx % 2 else shared_addr,
                                "precision_decimal": idx % 4,
                            }
                            for idx, cid in enumerate(all_9)
                        ],
                    },
                    *[
                        {
                            "name": f"pendle-amm-{cid}",
                            "binary": "pendle_recorder",
                            "instruments": [{"chain_id": cid, "market_address": shared_addr}],
                        }
                        for cid in all_9
                    ],
                ],
            }
        )
        self.assertEqual(validate_deployment(same_addr_lob, repo_root=root), [])

        for invalid_entry, expected_msg in (
            ({**susde, "chain_id": 10143}, r"chain_id must be one of 1, 56, 143, 196, 999, 4663, 8453, 9745, 42161"),
            ({**susde, "chain_id": 99901}, r"chain_id must be one of 1, 56, 143, 196, 999, 4663, 8453, 9745, 42161"),
            (
                {**susde, "chain_id": 196, "expected_pt_instrument": "PENDLELOB.4663.PT_SUSDE_28JAN2027_9BF15C"},
                r"expected_pt_instrument must match PENDLELOB\.196\.PT_",
            ),
            ({**susde, "precision_decimal": 4}, r"precision_decimal must be an integer between 0 and 3"),
            ({**susde, "precision_decimal": -1}, r"precision_decimal must be an integer between 0 and 3"),
            ({**susde, "precision_decimal": -4}, r"precision_decimal must be an integer between 0 and 3"),
            ({**susde, "precision_decimal": True}, r"precision_decimal must be an integer between 0 and 3"),
            (
                {**susde, "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"},
                r"expected_pt_instrument must match PENDLELOB\.143\.PT_",
            ),
            (
                {**susde, "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_28XYZ2027_9BF15C"},
                r"expected_pt_instrument must match PENDLELOB\.143\.PT_",
            ),
            (
                {**susde, "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_２８JAN2027_9BF15C"},
                r"expected_pt_instrument must match PENDLELOB\.143\.PT_",
            ),
            (
                {**susde, "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_28JAN2027_ABCDEF"},
                r"expected_pt_instrument must match PENDLELOB\.143\.PT_",
            ),
            (
                {**susde, "kind": "pt", "expected_yt_instrument": "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"},
                r"kind='pt' cannot set expected_yt_instrument",
            ),
        ):
            with self.assertRaisesRegex(ValueError, expected_msg):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte",
                        "colo": "fal",
                        "recorders": [
                            {
                                "name": "pendle-lob",
                                "binary": "pendle_lob_recorder",
                                "instruments": [invalid_entry],
                            }
                        ],
                    }
                )

    def test_config_rejects_recorded_instruments_in_extra_env(self) -> None:
        with self.assertRaisesRegex(ValueError, "set the recorded instruments with instruments"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [
                        {
                            "name": "coinbase",
                            "binary": "coinbase_recorder",
                            "instruments": [{"product_id": "MON-USD"}],
                            "extra_env": {"MARKET_DATA_RECORDED_INSTRUMENTS": "/tmp/x.json"},
                        }
                    ],
                }
            )

    def test_each_unit_carries_its_recorded_instruments(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": "kuru2",
                        "binary": "kuru2_recorder",
                        "instruments": [{"market_address": "0xc9de"}, {"market_address": "0xf2f7"}],
                    },
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    },
                ],
            }
        )
        kuru2, coinbase = config.recorders

        # Each unit points at its own file, so the list can grow without the
        # variable growing.
        for service in (kuru2, coinbase):
            self.assertIn(
                "Environment=MARKET_DATA_RECORDED_INSTRUMENTS="
                f"/etc/monte/recorded-instruments/{service.name}.json",
                recorder_unit(config, service),
            )
        # The shared env file would override every unit's list.
        self.assertNotIn("MARKET_DATA_RECORDED_INSTRUMENTS", env_example(config))

        with TemporaryDirectory() as tmp:
            written = generate_deployment(config, tmp)
            instruments_dir = Path(tmp) / "etc" / "recorded-instruments"
            self.assertIn(instruments_dir / "kuru2.json", written)
            self.assertEqual(
                json.loads((instruments_dir / "kuru2.json").read_text(encoding="utf-8")),
                {"instruments": [{"market_address": "0xc9de"}, {"market_address": "0xf2f7"}]},
            )
            self.assertEqual(
                sorted(path.name for path in instruments_dir.iterdir()),
                ["coinbase.json", "kuru2.json"],
            )

    def test_lighter_recorder_waits_out_the_websocket_rate_limit_window(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [
                    {
                        "name": "lighter",
                        "binary": "lighter_recorder",
                        "instruments": [{"market_index": 91}],
                    },
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    },
                ],
            }
        )

        lighter, coinbase = config.recorders
        self.assertIn("\nRestartSec=65\n", recorder_unit(config, lighter))
        self.assertIn("\nRestartSec=5\n", recorder_unit(config, coinbase))

    def test_an_entry_may_name_its_market_in_a_comment(self) -> None:
        recorder = {"name": "kuru2", "binary": "kuru2_recorder"}
        entry = {"market_address": "0xc9de", "comment": "KURU2.MONUSDC"}
        config = DeploymentConfig.from_dict(
            {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**recorder, "instruments": [entry]}]}
        )
        # Written to the unit's file as is; the recorder ignores the comment.
        self.assertEqual(config.recorders[0].instruments, (entry,))
        for instruments in (
            [{"market_address": "0xc9de", "comment": 1}],
            [{"comment": "KURU2.MONUSDC"}],
            # The same market twice, whatever its comments say.
            [entry, {"market_address": "0xc9de", "comment": "other"}],
        ):
            with self.assertRaisesRegex(ValueError, "recorder kuru2: .*instrument"):
                DeploymentConfig.from_dict(
                    {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**recorder, "instruments": instruments}]}
                )

    def test_every_recorder_lists_native_ids(self) -> None:
        # A recorder without an entry shape lists nothing, and an instrument
        # ID is no recorder's entry.
        with self.assertRaisesRegex(ValueError, "recorder new: new_recorder has no .* add it to NATIVE_ID_RECORDERS"):
            DeploymentConfig.from_dict(
                {
                    "repo_path": "/srv/monte", "colo": "fal",
                    "recorders": [{"name": "new", "binary": "new_recorder", "instruments": ["NEW.MONUSDC"]}],
                }
            )
        for binary in NATIVE_ID_RECORDERS:
            category = CATEGORY_RECORDERS.get(binary)
            extra_env = {} if category is None else {category[0]: category[1][0]}
            with self.subTest(binary=binary), self.assertRaisesRegex(ValueError, "invalid instrument"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "unit",
                                "binary": binary,
                                "instruments": ["KURU1.MONUSDC"],
                                "extra_env": extra_env,
                            }
                        ],
                    }
                )

    def test_category_recorders_list_their_venues_own_ids(self) -> None:
        for binary, entries in (
            ("binance_recorder", [{"category": "spot", "symbol": "BTCUSDT"}]),
            ("bitget_recorder", [{"category": "perp", "symbol": "BTCUSDT"}]),
            ("bybit_recorder", [{"category": "linear", "symbol": "BTCUSDT"}]),
            ("gate_recorder", [{"category": "perp", "symbol": "BTC_USDT"}]),
            ("kalshi_recorder", [{"category": "perp", "ticker": "KXBTCPERP"}]),
            ("kucoin_recorder", [{"category": "perp", "symbol": "XBTUSDTM"}]),
            ("okx_recorder", [{"inst_id": "BTC-USDT-SWAP"}]),
        ):
            env = {
                "binance_recorder": "BINANCE_CATEGORY",
                "bitget_recorder": "BITGET_CATEGORY",
                "bybit_recorder": "BYBIT_CATEGORY",
                "gate_recorder": "GATE_CATEGORY",
                "kalshi_recorder": "KALSHI_CATEGORY",
                "kucoin_recorder": "KUCOIN_CATEGORY",
                "okx_recorder": "OKX_CATEGORY",
            }[binary]
            category = "spot" if binary == "binance_recorder" else "perp"
            recorder = {"name": "unit", "binary": binary, "extra_env": {env: category}}
            for refused in (
                ["BINANCE.BTCUSDT"],
                [{**entries[0], "instrument": "X.Y"}],
                [{key: "" for key in entries[0]}],
                [{key: f" {value}" for key, value in entries[0].items()}],
                entries + entries,
            ):
                with self.assertRaisesRegex(ValueError, "recorder unit: .*instrument"):
                    DeploymentConfig.from_dict(
                        {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**recorder, "instruments": refused}]}
                    )
            config = DeploymentConfig.from_dict(
                {"repo_path": "/srv/monte", "colo": "fal", "recorders": [{**recorder, "instruments": entries}]}
            )
            self.assertEqual(validate_deployment(config, repo_root="."), [], binary)

    def test_validate_rejects_entries_of_the_other_category(self) -> None:
        # The recorder would refuse to start on them.
        recorders = [
            ("binance-spot", "binance_recorder", "BINANCE_CATEGORY", "spot",
             {"category": "perp", "symbol": "BTCUSDT"}),
            ("bitget-spot", "bitget_recorder", "BITGET_CATEGORY", "spot",
             {"category": "perp", "symbol": "BTCUSDT"}),
            ("bybit-spot", "bybit_recorder", "BYBIT_CATEGORY", "spot",
             {"category": "linear", "symbol": "BTCUSDT"}),
            ("gate-spot", "gate_recorder", "GATE_CATEGORY", "spot",
             {"category": "perp", "symbol": "BTC_USDT"}),
            ("kalshi-event", "kalshi_recorder", "KALSHI_CATEGORY", "event",
             {"category": "perp", "ticker": "KXBTCPERP"}),
            ("kucoin-spot", "kucoin_recorder", "KUCOIN_CATEGORY", "spot",
             {"category": "perp", "symbol": "XBTUSDTM"}),
            ("okx-perp", "okx_recorder", "OKX_CATEGORY", "perp", {"inst_id": "BTC-USDT"}),
        ]
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {"name": name, "binary": binary, "instruments": [entry],
                     "extra_env": {env: category}}
                    for name, binary, env, category, entry in recorders
                ],
            }
        )

        self.assertEqual(
            validate_deployment(config, repo_root="."),
            [
                "binance-spot: a spot unit cannot record {'category': 'perp', 'symbol': 'BTCUSDT'}",
                "bitget-spot: a spot unit cannot record {'category': 'perp', 'symbol': 'BTCUSDT'}",
                "bybit-spot: a spot unit cannot record {'category': 'linear', 'symbol': 'BTCUSDT'}",
                "gate-spot: a spot unit cannot record {'category': 'perp', 'symbol': 'BTC_USDT'}",
                "kalshi-event: a event unit cannot record {'category': 'perp', 'ticker': 'KXBTCPERP'}",
                "kucoin-spot: a spot unit cannot record {'category': 'perp', 'symbol': 'XBTUSDTM'}",
                "okx-perp: a perp unit cannot record {'inst_id': 'BTC-USDT'}",
            ],
        )

    def test_the_shared_env_file_leaves_the_category_to_each_unit(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": f"binance-{category}",
                        "binary": "binance_recorder",
                        "instruments": [{"category": category, "symbol": "BTCUSDT"}],
                        "extra_env": {"BINANCE_CATEGORY": category, "SEGMENT_SECONDS": "900"},
                    }
                    for category in ("spot", "perp")
                ],
            }
        )

        # Every unit reads this one file, and systemd lets EnvironmentFile=
        # override Environment=, so a BINANCE_CATEGORY line here would set the
        # category for both units: the last one written wins and one category
        # goes unrecorded.
        self.assertNotIn("BINANCE_CATEGORY", env_example(config))
        for category in ("spot", "perp"):
            service = next(s for s in config.recorders if s.name == f"binance-{category}")
            self.assertIn(f"Environment=BINANCE_CATEGORY={category}", recorder_unit(config, service))

    def test_the_shared_env_file_does_not_override_any_recorders_settings(self) -> None:
        config = DeploymentConfig.from_file(
            Path(__file__).resolve().parents[1]
            / "control-repo-example/deploy/hosts/fal0/production-services.json"
        )
        shared = dict(
            line.split("=", 1)
            for line in env_example(config).splitlines()
            if not line.startswith("#")
        )
        for service in config.recorders:
            for key, value in service.extra_env.items():
                self.assertEqual(shared.get(key, value), value, f"{service.name} {key}")
        # Only some recorders set it, and the rest must not get it.
        self.assertNotIn("START_BLOCK", shared)

    def test_the_shared_env_file_leaves_the_databento_dataset_to_each_unit(self) -> None:
        names = {"EQUS.MINI": "databento", "XNAS.BASIC": "databento-xnasb"}
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "recorders": [
                    {
                        "name": name,
                        "binary": "databento_recorder",
                        "instruments": [{"raw_symbol": "ANT"}],
                        "extra_env": {"DATABENTO_DATASET": dataset},
                    }
                    for dataset, name in names.items()
                ],
            }
        )

        self.assertEqual(validate_deployment(config, repo_root="."), [])
        # As with the category above: a line here would give both units the
        # dataset written last.
        self.assertNotIn("DATABENTO_DATASET", env_example(config))
        for dataset, name in names.items():
            service = next(s for s in config.recorders if s.name == name)
            self.assertIn(f"Environment=DATABENTO_DATASET={dataset}", recorder_unit(config, service))

    def test_stats_job_discovers_instruments_with_local_segments(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "market_data_root": "/data/market_data",
                "catalog_root": "/data/catalog",
                "market_stats_job": {
                    "enabled": True,
                    "catalog_root": "/data/stats-catalog",
                    "database_upload": True,
                },
            }
        )
        with TemporaryDirectory() as tmp:
            generate_deployment(config, tmp)
            script = (Path(tmp) / "bin" / "monte-hourly-market-stats.sh").read_text(
                encoding="utf-8"
            )

        self.assertIn("STATS_CATALOG_ROOT=/data/stats-catalog", script)
        export = script.index("metadata_db.py export-manifests")
        stats = script.index("hourly_market_stats.py")
        upload = script.index("hourly_market_stats_db.py upsert")
        self.assertLess(export, stats)
        self.assertLess(stats, upload)
        # The shared catalog lists only uploaded segments; the upload backlog
        # would otherwise hide instruments whose files are on this host.
        self.assertIn("--status closed_local", script)
        self.assertIn("--status upload_pending", script)
        self.assertIn("--status uploading", script)
        self.assertIn('--catalog-root "$DISCOVERY_ROOT"', script)
        self.assertIn('DISCOVERY_ROOT="$CATALOG_ROOT"', script)
        # A failed instrument skips; computed rows still upload, and the
        # job still exits nonzero.
        self.assertIn("--keep-going", script)
        self.assertLess(script.index("set +e"), stats)
        self.assertLess(script.index("STATS_STATUS=$?"), upload)
        self.assertTrue(script.rstrip().endswith('exit "$STATS_STATUS"'))
        self.assertLess(script.index('rm -f "$OUTPUT_PATH"'), stats)

    def test_stats_job_script_runs_under_bash(self) -> None:
        """Run the generated script with stub python and psql to check its flow."""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            log = root / "calls.log"
            stub = root / "stub_python"
            stub.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env bash",
                        f'echo "$1" >> {log}',
                        'if [[ "$1" == *hourly_market_stats.py ]]; then',
                        '  while [ $# -gt 0 ]; do',
                        '    if [ "$1" = --output ]; then echo "instrument,date" > "$2"; fi',
                        "    shift",
                        "  done",
                        "  exit 1",
                        "fi",
                    ]
                ),
                encoding="utf-8",
            )
            stub.chmod(0o755)
            config = DeploymentConfig.from_dict(
                {
                    "repo_path": str(root), "colo": "fal",
                    "python_bin": str(stub),
                    "market_data_root": str(root / "market_data"),
                    "catalog_root": str(root / "catalog"),
                    "market_stats_job": {
                        "enabled": True,
                        "output_root": str(root / "out"),
                        "catalog_root": str(root / "stats-catalog"),
                        "database_upload": True,
                    },
                }
            )
            generate_deployment(config, root / "bundle")
            script = root / "bundle" / "bin" / "monte-hourly-market-stats.sh"

            result = subprocess.run(
                ["bash", str(script)],
                env={
                    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                    "MONTE_STATS_DATE": "2026-10-15",
                    "MARKET_DATA_SEGMENTS_DATABASE_URL": "postgresql://example",
                },
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(
                log.read_text(encoding="utf-8").split(),
                [
                    "scripts/market_data/metadata_db.py",
                    "scripts/market_data/hourly_market_stats.py",
                    "scripts/market_data/hourly_market_stats_db.py",
                ],
            )

    def _fetching_stats_job(self, root: Path) -> Path:
        """Generate a fetching stats job whose python is a stub that logs each
        script it runs, and fakes the fetch into the market-data root."""
        log = root / "calls.log"
        stub = root / "stub_python"
        stub.write_text(
            "\n".join(
                [
                    "#!/usr/bin/env bash",
                    f'echo "$1" >> {log}',
                    'if [[ "$1" == *await_uploads.py ]]; then exit "${STUB_AWAIT_EXIT:-0}"; fi',
                    'if [[ "$1" == *hourly_market_stats.py ]]; then',
                    '  while [ $# -gt 0 ]; do',
                    '    case "$1" in',
                    f'      --market-data-root) mkdir -p "$2" && touch "$2/segment.avro" && echo "$2" > {root}/scratch;;',
                    '      --output) echo "instrument,date" > "$2";;',
                    "    esac",
                    "    shift",
                    "  done",
                    "fi",
                ]
            ),
            encoding="utf-8",
        )
        stub.chmod(0o755)
        config = DeploymentConfig.from_dict(
            {
                "repo_path": str(root), "colo": "fal",
                "python_bin": str(stub),
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/monte/rclone.conf",
                "market_stats_job": {
                    "enabled": True,
                    "fetch": True,
                    "output_root": str(root / "out"),
                    "database_upload": True,
                },
            }
        )
        generate_deployment(config, root / "bundle")
        return root / "bundle" / "bin" / "monte-hourly-market-stats.sh"

    def _run_stats_job(self, script: Path, **env: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(script)],
            env={
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "MONTE_STATS_DATE": "2026-10-15",
                **env,
            },
            capture_output=True,
            text=True,
            check=False,
        )

    def test_fetching_stats_job_waits_for_uploads_and_deletes_its_fetch(self) -> None:
        urls = {
            "MARKET_DATA_SEGMENTS_DATABASE_URL": "postgresql://segments",
            "MARKET_STATS_DATABASE_URL": "postgresql://stats",
        }
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = self._fetching_stats_job(root)
            result = self._run_stats_job(script, **urls)

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                (root / "calls.log").read_text(encoding="utf-8").split(),
                [
                    "scripts/market_data/await_uploads.py",
                    "scripts/market_data/metadata_db.py",
                    "scripts/market_data/hourly_market_stats.py",
                    "scripts/market_data/hourly_market_stats_db.py",
                ],
            )
            scratch = Path((root / "scratch").read_text(encoding="utf-8").strip())
            self.assertTrue(str(scratch).startswith(str(root / "out")))
            self.assertFalse(scratch.exists())
            self.assertEqual(
                sorted(path.name for path in (root / "out").iterdir()),
                ["hourly-market-stats-2026-10-15.csv"],
            )

            # Uploads that never finish fail the day before anything is fetched.
            (root / "calls.log").unlink()
            result = self._run_stats_job(script, STUB_AWAIT_EXIT="1", **urls)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(
                (root / "calls.log").read_text(encoding="utf-8").split(),
                ["scripts/market_data/await_uploads.py"],
            )
            self.assertFalse(any(p.name.startswith(".fetch-") for p in (root / "out").iterdir()))

            # So does an env file missing a URL.
            (root / "calls.log").unlink()
            result = self._run_stats_job(script, MARKET_STATS_DATABASE_URL="postgresql://stats")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("MARKET_DATA_SEGMENTS_DATABASE_URL", result.stderr)
            self.assertFalse((root / "calls.log").exists())

    def test_generate_writes_the_stats_job_as_the_host_runs_it(self) -> None:
        def generate(job: dict, mode: str) -> Path:
            config_path = root / "services.json"
            config_path.write_text(
                json.dumps(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "rclone_remote": "hetzner:team-bucket",
                        "rclone_config_path": "/etc/monte/rclone.conf",
                        "market_stats_job": job,
                    }
                ),
                encoding="utf-8",
            )
            out = root / f"bundle-{mode}"
            with contextlib.redirect_stdout(io.StringIO()):
                main(
                    [
                        "generate",
                        "--config",
                        str(config_path),
                        "--output-dir",
                        str(out),
                        "--market-stats-job",
                        mode,
                    ]
                )
            return out

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            job = {"enabled": True, "database_upload": True}

            configured = generate(job, "config")
            script = (configured / "bin" / "monte-hourly-market-stats.sh").read_text(
                encoding="utf-8"
            )
            self.assertNotIn("--fetch", script)
            self.assertFalse((configured / "etc" / "monte-market-stats.env.example").exists())

            off = generate(job, "off")
            self.assertFalse((off / "bin" / "monte-hourly-market-stats.sh").exists())
            self.assertFalse((off / "systemd" / "monte-hourly-market-stats.timer").exists())

            fetching = generate(job, "fetch")
            script = (fetching / "bin" / "monte-hourly-market-stats.sh").read_text(
                encoding="utf-8"
            )
            self.assertIn("--fetch", script)
            self.assertIn("scripts/market_data/await_uploads.py", script)
            self.assertEqual(
                (fetching / "etc" / "monte-market-stats.env.example").read_text(
                    encoding="utf-8"
                ),
                "# Environment for the hourly market stats job alone.\n"
                "RCLONE_CONFIG=/etc/monte/rclone.conf\n"
                "# The segment index, to wait for the day's uploads and list them.\n"
                "MARKET_DATA_SEGMENTS_DATABASE_URL=\n"
                "# Where the day's rows are loaded.\n"
                "MARKET_STATS_DATABASE_URL=\n",
            )

            with self.assertRaisesRegex(ValueError, "nothing to fetch for"):
                generate({"enabled": False}, "fetch")

    def test_config_rejects_a_market_config_on_a_recorder(self) -> None:
        # No recorder reads a market config; a stale host file must say so.
        for key in ("config_env", "config_path"):
            with self.assertRaisesRegex(ValueError, f"recorder coinbase: remove {key}"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte", "colo": "fal",
                        "recorders": [
                            {
                                "name": "coinbase",
                                "binary": "coinbase_recorder",
                                "instruments": [{"product_id": "MON-USD"}],
                                key: "x",
                            }
                        ],
                    }
                )

    def test_validate_deployment_reports_missing_binary_and_config(self) -> None:
        with patch.dict(NATIVE_ID_RECORDERS, {"missing_writer": {"market_id": int}}):
            self._validate_deployment_reports_missing_binary_and_config()

    def _validate_deployment_reports_missing_binary_and_config(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "rclone_remote": "missing-colon",
                "rclone_config_path": "relative-rclone.conf",
                "market_stats_job": {
                    "enabled": True,
                    "output_format": "parquet",
                    "sample_interval_ms": 0,
                    "fetch": True,
                    "database_upload": True,
                    "database_table": "bad-table",
                },
                "recorders": [
                    {
                        "name": "bad",
                        "binary": "missing_writer",
                        "instruments": [{"market_id": 1}],
                    },
                    {
                        "name": "bad",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    },
                ],
            }
        )

        errors = validate_deployment(config, repo_root=".")

        self.assertTrue(any("rclone_remote" in error for error in errors))
        self.assertTrue(any("rclone_config_path" in error for error in errors))
        self.assertTrue(any("is not a recorder in" in error for error in errors))
        self.assertTrue(any("duplicate recorder unit" in error for error in errors))
        self.assertTrue(any("output_format" in error for error in errors))
        self.assertTrue(any("database_upload" in error for error in errors))
        self.assertTrue(any("database_table" in error for error in errors))
        self.assertTrue(any("sample_interval_ms" in error for error in errors))

    def test_validation_reports_a_repo_root_without_the_recorder_list(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "rclone_remote": "bad",
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        with TemporaryDirectory() as root:
            errors = validate_deployment(config, repo_root=root)

        self.assertTrue(any("cannot read the recorder list" in error for error in errors))
        # The other problems are still reported, and no recorder is called unknown.
        self.assertTrue(any("rclone_remote" in error for error in errors))
        self.assertFalse(any("is not a recorder in" in error for error in errors))

    def test_viewer_unit_matches_the_unit_running_in_production(self) -> None:
        """The generated unit is meant to replace a hand-installed one, so
        adopting it must not change how the viewer runs, apart from the
        memory limit and CPU weight added on top."""
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "user": "monte",
                "group": "monte",
                "env_file": "/etc/monte/monte.env",
                "viewer_service": {"enabled": True},
            }
        )

        self.assertEqual(
            viewer_unit(config),
            """[Unit]
Description=monte realtime LiveViewer
Wants=network-online.target nats-server.service
After=network-online.target nats-server.service

[Service]
User=monte
Group=monte
WorkingDirectory=/srv/monte
EnvironmentFile=/etc/monte/monte.env
Environment=NATS_URL=nats://127.0.0.1:4222
Environment=LIVE_VIEWER_BIND=127.0.0.1:8787
Environment=LIVE_VIEWER_SUBJECTS=md.*.*.*
ExecStart=/srv/monte/target/release/live_viewer
Restart=always
RestartSec=5
KillSignal=SIGINT
TimeoutStopSec=30
LimitNOFILE=1048576
MemoryMax=2G
CPUWeight=20

[Install]
WantedBy=multi-user.target
""",
        )

    def test_viewer_unit_carries_optional_settings(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "viewer_service": {
                    "enabled": True,
                    "bind": "0.0.0.0:9000",
                    "subjects": ["md.kuru.*.*", "md.coinbase.*.*"],
                    "strategy_subjects": ["strategy.*.status", "strategy.*.log"],
                    "book_depth": 25,
                    "allowed_origins": ["https://viewer.example.com"],
                    "read_only": True,
                },
            }
        )
        unit = viewer_unit(config)

        self.assertIn("Environment=LIVE_VIEWER_BIND=0.0.0.0:9000", unit)
        self.assertIn(
            "Environment=LIVE_VIEWER_SUBJECTS=md.kuru.*.*,md.coinbase.*.*", unit
        )
        self.assertIn(
            "Environment=LIVE_VIEWER_STRATEGY_SUBJECTS="
            "strategy.*.status,strategy.*.log",
            unit,
        )
        self.assertIn("Environment=LIVE_VIEWER_BOOK_DEPTH=25", unit)
        self.assertIn(
            "Environment=LIVE_VIEWER_ALLOWED_ORIGINS=https://viewer.example.com",
            unit,
        )
        self.assertIn("Environment=LIVE_VIEWER_READ_ONLY=true", unit)
        self.assertIn("ExecStart=/srv/monte/target/release/live_viewer --read-only", unit)

        writable = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "viewer_service": {"enabled": True, "read_only": False},
            }
        )
        writable_unit = viewer_unit(writable)
        self.assertNotIn("LIVE_VIEWER_READ_ONLY", writable_unit)
        self.assertIn("ExecStart=/srv/monte/target/release/live_viewer\n", writable_unit)

    def test_viewer_service_rejects_non_bool_read_only(self) -> None:
        for bad in ("true", 1, None):
            with self.assertRaisesRegex(ValueError, "viewer_service.read_only"):
                DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/monte",
                        "colo": "fal",
                        "viewer_service": {"enabled": True, "read_only": bad},
                    }
                )

    def test_viewer_unit_is_only_generated_when_enabled(self) -> None:
        enabled = DeploymentConfig.from_dict(
            {"repo_path": "/srv/monte", "colo": "fal", "viewer_service": {"enabled": True}}
        )
        read_only = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "viewer_service": {"enabled": True, "read_only": True},
            }
        )
        disabled = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal"})
        unit_name = "monte-live-viewer.service"

        with TemporaryDirectory() as tmp:
            written = generate_deployment(enabled, tmp)
            self.assertIn(Path(tmp) / "systemd" / unit_name, written)
            readme = (Path(tmp) / "README.md").read_text()
            self.assertIn(unit_name, readme)
            self.assertIn("It is not read-only", readme)
        with TemporaryDirectory() as tmp:
            written = generate_deployment(read_only, tmp)
            self.assertIn(Path(tmp) / "systemd" / unit_name, written)
            readme = (Path(tmp) / "README.md").read_text()
            self.assertIn(unit_name, readme)
            self.assertIn("in read-only mode", readme)
            self.assertNotIn("It is not read-only", readme)
        with TemporaryDirectory() as tmp:
            written = generate_deployment(disabled, tmp)
            self.assertNotIn(Path(tmp) / "systemd" / unit_name, written)

    def test_validate_rejects_strategy_subjects_without_the_log_subject(self) -> None:
        config = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte", "colo": "fal",
                "viewer_service": {
                    "enabled": True,
                    "bind": "8787",
                    "book_depth": 0,
                    "strategy_subjects": ["strategy.*.status"],
                },
            }
        )

        errors = validate_deployment(config, repo_root=".")

        self.assertTrue(any("strategy.*.log" in error for error in errors))
        self.assertTrue(any("viewer_service.bind" in error for error in errors))
        self.assertTrue(any("book_depth" in error for error in errors))


if __name__ == "__main__":
    unittest.main()


class SegmentCompactionDeploymentTests(unittest.TestCase):
    RECORDER = {
        "name": "coinbase",
        "binary": "coinbase_recorder",
        "instruments": [{"product_id": "MON-USD"}],
    }

    def config(self, compaction: dict | None, recorder: dict | None = None) -> DeploymentConfig:
        data = {"repo_path": "/srv/monte", "colo": "fal", "recorders": [recorder or self.RECORDER]}
        if compaction is not None:
            data["segment_compaction"] = compaction
        return DeploymentConfig.from_dict(data)

    def test_without_compaction_recorders_announce_to_the_segment_spool(self) -> None:
        config = self.config(None)
        unit = recorder_unit(config, config.recorders[0])
        self.assertIn("Environment=MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool", unit)
        self.assertNotIn("AVRO_ZSTD_LEVEL", unit)
        with TemporaryDirectory() as tmp:
            generate_deployment(config, tmp)
            self.assertFalse((Path(tmp) / "systemd" / "monte-segment-compactor.service").exists())

    def test_with_compaction_recorders_write_fast_and_the_compactor_archives(self) -> None:
        config = self.config({"enabled": True})
        unit = recorder_unit(config, config.recorders[0])
        # Recorders hand segments to the compactor, at a cheap level.
        self.assertIn("Environment=MARKET_DATA_SEGMENT_SPOOL=/data/monte-compaction-spool", unit)
        self.assertIn("Environment=AVRO_ZSTD_LEVEL=3", unit)
        self.assertNotIn("/data/monte-segment-spool", unit)
        self.assertNotIn("MARKET_DATA_SEGMENT_SPOOL", env_example(config))
        with TemporaryDirectory() as tmp:
            written = generate_deployment(config, tmp)
            path = Path(tmp) / "systemd" / "monte-segment-compactor.service"
            self.assertIn(path, written)
            compactor = path.read_text(encoding="utf-8")
        for line in (
            "Environment=MARKET_DATA_COMPACTION_SPOOL=/data/monte-compaction-spool",
            "Environment=MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool",
            "Environment=MARKET_DATA_ROOT=/data/market_data/fal",
            "Environment=ARCHIVE_ZSTD_LEVEL=9",
            "Environment=COMPACTION_WORKERS=2",
            "ExecStart=/srv/monte/target/release/segment_compactor",
            "Restart=always",
            "Nice=19",
            "CPUWeight=20",
            "IOSchedulingClass=idle",
        ):
            self.assertIn(f"\n{line}\n", compactor)
        self.assertEqual(validate_deployment(config, repo_root=Path(__file__).resolve().parents[1]), [])

    def test_compaction_rejects_settings_it_owns_or_cannot_honor(self) -> None:
        repo_root = Path(__file__).resolve().parents[1]
        recorder = dict(self.RECORDER, extra_env={"AVRO_ZSTD_LEVEL": "19"})
        errors = validate_deployment(self.config({"enabled": True}, recorder), repo_root=repo_root)
        self.assertTrue(any("sets AVRO_ZSTD_LEVEL" in error for error in errors), errors)
        # Without compaction a recorder keeps its own level.
        self.assertEqual(
            validate_deployment(self.config(None, recorder), repo_root=repo_root), []
        )
        errors = validate_deployment(
            self.config(
                {
                    "enabled": True,
                    "archive_zstd_level": 23,
                    "workers": 0,
                    "spool_root": "/data/monte-segment-spool",
                }
            ),
            repo_root=repo_root,
        )
        for expected in ("archive_zstd_level", "workers", "must differ"):
            self.assertTrue(any(expected in error for error in errors), (expected, errors))



class DirectSocketTests(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    BINANCE = {
        "name": "binance-perp",
        "binary": "binance_recorder",
        "extra_env": {"BINANCE_CATEGORY": "perp"},
        "instruments": [{"category": "perp", "symbol": "BTCUSDT"}],
    }

    def config(self, **recorder) -> DeploymentConfig:
        return DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "recorders": [dict(self.BINANCE, **recorder)],
            }
        )

    def errors(self, config: DeploymentConfig) -> list[str]:
        return validate_deployment(config, repo_root=self.REPO_ROOT)

    def test_a_recorder_serves_no_socket_unless_asked(self) -> None:
        for config in (self.config(), self.config(direct_socket=False)):
            unit = recorder_unit(config, config.recorders[0])
            self.assertNotIn("RuntimeDirectory", unit)
            self.assertNotIn("MARKET_DATA_DIRECT_SOCKET", unit)
            self.assertEqual(self.errors(config), [])

    def test_a_direct_socket_gets_a_private_directory_of_its_own(self) -> None:
        config = self.config(direct_socket=True)
        self.assertEqual(self.errors(config), [])
        unit = recorder_unit(config, config.recorders[0])
        self.assertIn(
            "\nRuntimeDirectory=monte-md-binance-perp\n"
            "RuntimeDirectoryMode=0700\n"
            "Environment=MARKET_DATA_DIRECT_SOCKET=/run/monte-md-binance-perp/md.sock\n",
            unit,
        )
        self.assertLess(unit.index("RuntimeDirectory="), unit.index("ExecStart="))

    def test_a_ring_size_reaches_the_recorder_only_when_set(self) -> None:
        default = self.config(direct_socket=True)
        self.assertNotIn("RING_MIB", recorder_unit(default, default.recorders[0]))
        config = self.config(direct_socket=True, direct_ring_mib=4)
        self.assertEqual(self.errors(config), [])
        unit = recorder_unit(config, config.recorders[0])
        self.assertIn("\nEnvironment=MARKET_DATA_DIRECT_RING_MIB=4\n", unit)

    def test_an_instrument_can_have_its_own_ring_size(self) -> None:
        config = self.config(
            direct_socket=True,
            direct_ring_mib=4,
            direct_ring_mib_overrides={"BINANCE.ETHUSDTP": 8, "BINANCE.BTCUSDTP": 16},
        )
        self.assertEqual(self.errors(config), [])
        self.assertIn(
            "\nEnvironment=MARKET_DATA_DIRECT_RING_MIB=4\n"
            "Environment=MARKET_DATA_DIRECT_RING_MIB_OVERRIDES="
            "BINANCE.BTCUSDTP=16,BINANCE.ETHUSDTP=8\n",
            recorder_unit(config, config.recorders[0]),
        )
        none = self.config(direct_socket=True, direct_ring_mib_overrides={})
        self.assertNotIn("RING_MIB", recorder_unit(none, none.recorders[0]))

    def test_a_ring_size_for_another_venue_is_refused(self) -> None:
        sizes = {"BINANCE.BTCUSDTP": 16, "OKX.BTCUSDTP": 16}
        errors = self.errors(self.config(direct_socket=True, direct_ring_mib_overrides=sizes))
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("OKX.BTCUSDTP, but this recorder publishes BINANCE", errors[0])

    def test_a_renamed_venue_can_have_ring_sizes(self) -> None:
        for instrument in ("KURU1.MONUSDC", "KURU.MONUSDC"):
            config = self.config(
                name="kuru",
                binary="kuru_recorder",
                extra_env={},
                instruments=[{"market_address": "0x" + "1" * 40}],
                direct_socket=True,
                direct_ring_mib_overrides={instrument: 8},
            )
            errors = [error for error in self.errors(config) if "ring" in error]
            self.assertEqual(errors, [])
            self.assertIn("=KURU1.MONUSDC=8\n", recorder_unit(config, config.recorders[0]))

    def test_bad_ring_size_overrides_are_refused(self) -> None:
        for sizes, fragment in (
            ([16], "must map instrument IDs"),
            ({"BTCUSDTP": 16}, "not an instrument ID"),
            ({"BINANCE.BTC USDTP": 16}, "not an instrument ID"),
            ({"BINANCE.BTCUSDTP=8,BINANCE.ETHUSDTP": 16}, "not an instrument ID"),
            ({"BINANCE.BTCUSDTP": 3}, "BINANCE.BTCUSDTP must be a whole number from 4 to 256"),
            ({"BINANCE.BTCUSDTP": None}, "needs a size"),
            ({"KURU.MONUSDC": 8, "KURU1.MONUSDC": 8}, "twice"),
            ({"BINANCE.BTCUSDTP": 16, "BINANCE.btcusdtp": 8}, "twice"),
            ({"BINANCE.BTC-USDTP": 16, "BINANCE.BTC_USDTP": 8}, "twice"),
        ):
            with self.subTest(sizes=sizes):
                with self.assertRaisesRegex(ValueError, fragment):
                    self.config(direct_socket=True, direct_ring_mib_overrides=sizes)

    def test_a_bad_ring_size_is_refused(self) -> None:
        for size in (0, 3, 257, 4.0, "4", True):
            with self.subTest(size=size):
                with self.assertRaisesRegex(ValueError, "whole number from 4 to 256"):
                    self.config(direct_socket=True, direct_ring_mib=size)

    def test_settings_that_cannot_work_are_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "direct_socket must be true or false"):
            self.config(direct_socket="/tmp/md.sock")
        by_hand = {"BINANCE_CATEGORY": "perp", "MARKET_DATA_DIRECT_SOCKET": "/tmp/md.sock"}
        for recorder, fragment in (
            ({"extra_env": by_hand}, "sets MARKET_DATA_DIRECT_SOCKET"),
            (
                {"extra_env": {"BINANCE_CATEGORY": "perp", "MARKET_DATA_DIRECT_RING_MIB": "4"}},
                "give it direct_ring_mib",
            ),
            ({"direct_ring_mib": 4}, "direct_ring_mib needs direct_socket"),
            (
                {"direct_ring_mib_overrides": {"BINANCE.BTCUSDTP": 16}},
                "direct_ring_mib_overrides needs direct_socket",
            ),
            ({"direct_socket": True, "name": "binance/../perp"}, "needs a name of letters"),
            ({"direct_socket": True, "name": "b" * 100}, "name too long"),
        ):
            errors = self.errors(self.config(**recorder))
            self.assertTrue(any(fragment in error for error in errors), (fragment, errors))


class DirectWakerTests(unittest.TestCase):
    UNIT = "monte-direct-waker.service"
    ENV = "Environment=MARKET_DATA_DIRECT_WAKER=/run/monte-direct-waker/waker.sock\n"

    def config(self, recorder: dict | None = None, **settings) -> DeploymentConfig:
        direct = dict(DirectSocketTests.BINANCE, direct_socket=True)
        other = {
            "name": "coinbase",
            "binary": "coinbase_recorder",
            "instruments": [{"product_id": "MON-USD"}],
        }
        data = {
            "repo_path": "/srv/monte",
            "colo": "fal",
            "recorders": [dict(direct, **(recorder or {})), other],
            "cpu_isolation": {"cpu_count": 8, "isolated_cpus": [6, 7]},
            "direct_waker": {"cpu": 6},
        }
        return DeploymentConfig.from_dict(data | settings)

    def errors(self, config: DeploymentConfig) -> list[str]:
        return validate_deployment(config, repo_root=DirectSocketTests.REPO_ROOT)

    def install(self, config: DeploymentConfig) -> str:
        return "\n".join(direct_waker.install_commands(config, "sudo "))

    def test_without_one_nothing_is_installed(self) -> None:
        config = self.config(direct_waker=None)
        self.assertEqual(self.errors(config), [])
        self.assertNotIn("DIRECT_WAKER", recorder_unit(config, config.recorders[0]))
        with TemporaryDirectory() as tmp:
            generate_deployment(config, tmp)
            self.assertFalse((Path(tmp) / "systemd" / self.UNIT).exists())
        # One from an earlier config is stopped.
        self.assertIn(f"systemctl disable --now {self.UNIT}", self.install(config))

    def test_it_runs_on_its_own_core_for_the_recorders_with_a_socket(self) -> None:
        config = self.config()
        self.assertEqual(self.errors(config), [])
        self.assertIn(self.ENV, recorder_unit(config, config.recorders[0]))
        self.assertNotIn("DIRECT_WAKER", recorder_unit(config, config.recorders[1]))
        with TemporaryDirectory() as tmp:
            written = generate_deployment(config, tmp)
            path = Path(tmp) / "systemd" / self.UNIT
            self.assertIn(path, written)
            unit = path.read_text(encoding="utf-8")
        for line in (
            self.ENV.strip(),
            "Environment=DIRECT_WAKER_CPU=6",
            "RuntimeDirectory=monte-direct-waker",
            "RuntimeDirectoryMode=0700",
            "Slice=monte-isolated.slice",
            "AllowedCPUs=0-6",
            "ExecStart=/srv/monte/target/release/direct_waker",
            "Restart=always",
            "WatchdogSec=5",
            "WatchdogSignal=SIGKILL",
        ):
            self.assertIn(f"\n{line}\n", unit)
        # Keeps trying however often it fails. Only `[Unit]` takes this.
        self.assertIn("StartLimitIntervalSec=0", unit.split("[Service]")[0])
        self.assertIn(f"sudo systemctl restart {self.UNIT}", self.install(config))

    def test_settings_that_cannot_work_are_refused(self) -> None:
        for value in (True, 6, {}, {"cpu": "6"}, {"cpu": True}, {"cpu": -1}, {"cpu": 6, "x": 1}):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "direct_waker"):
                    self.config(direct_waker=value)
        by_hand = {"BINANCE_CATEGORY": "perp", "MARKET_DATA_DIRECT_WAKER": "/tmp/w.sock"}
        for config, fragment in (
            (self.config({"direct_socket": False}), "needs a recorder with direct_socket"),
            (self.config({"extra_env": by_hand}), "sets MARKET_DATA_DIRECT_WAKER"),
            (self.config({"busy_poll_cpu": 6}), "CPU 6 is given to more than one"),
            (self.config(direct_waker={"cpu": 5}), "CPU 5 is not in"),
            (self.config(cpu_isolation=None), "need cpu_isolation.isolated_cpus"),
        ):
            errors = self.errors(config)
            self.assertTrue(any(fragment in error for error in errors), (fragment, errors))


class CpuIsolationTests(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    BINANCE = {
        "name": "binance-perp",
        "binary": "binance_recorder",
        "extra_env": {"BINANCE_CATEGORY": "perp"},
        "instruments": [{"category": "perp", "symbol": "BTCUSDT"}],
    }
    OKX = {
        "name": "okx-perp",
        "binary": "okx_recorder",
        "extra_env": {"OKX_CATEGORY": "perp"},
        "instruments": [{"inst_id": "BTC-USDT-SWAP"}],
    }

    def config(self, isolation=None, recorders=None) -> DeploymentConfig:
        data = {
            "repo_path": "/srv/monte",
            "colo": "fal",
            "recorders": recorders if recorders is not None else [self.BINANCE, self.OKX],
        }
        if isolation is not None:
            data["cpu_isolation"] = isolation
        return DeploymentConfig.from_dict(data)

    def dropins(self, config: DeploymentConfig) -> dict[str, str]:
        with TemporaryDirectory() as tmp:
            generate_deployment(config, tmp)
            systemd = Path(tmp) / "systemd"
            return {
                path.parent.name: path.read_text(encoding="utf-8")
                for path in systemd.glob("*/cpu-isolation.conf")
            }

    def errors(self, config: DeploymentConfig) -> list[str]:
        return validate_deployment(config, repo_root=self.REPO_ROOT)

    def test_without_isolation_nothing_is_limited(self) -> None:
        config = self.config()
        unit = recorder_unit(config, config.recorders[0])
        for absent in ("Slice=", "AllowedCPUs", "MARKET_DATA_BUSY_POLL", "MARKET_DATA_PIN_CPU"):
            self.assertNotIn(absent, unit)
        # Written empty, which lifts a limit an earlier deploy set.
        self.assertEqual(
            self.dropins(config),
            {
                "system.slice.d": "[Slice]\nAllowedCPUs=\n",
                "user.slice.d": "[Slice]\nAllowedCPUs=\n",
                "init.scope.d": "[Scope]\nAllowedCPUs=\n",
            },
        )
        self.assertEqual(self.errors(config), [])

    def test_a_busy_polling_recorder_gets_its_core_and_everything_else_the_rest(self) -> None:
        binance = dict(self.BINANCE, busy_poll_cpu=7)
        config = self.config({"cpu_count": 8, "isolated_cpus": [7]}, [binance, self.OKX])
        self.assertEqual(self.errors(config), [])
        unit = recorder_unit(config, config.recorders[0])
        for line in (
            "Environment=MARKET_DATA_BUSY_POLL=1",
            "Environment=MARKET_DATA_PIN_CPU=7",
            # Out of system.slice, which may not use CPU 7.
            "Slice=monte-isolated.slice",
            "AllowedCPUs=0-7",
        ):
            self.assertIn(f"\n{line}\n", unit)
        self.assertLess(unit.index("AllowedCPUs"), unit.index("ExecStart="))
        # The other recorder stays in system.slice, on the shared CPUs.
        self.assertNotIn("Slice=", recorder_unit(config, config.recorders[1]))
        dropins = self.dropins(config)
        self.assertEqual(dropins["system.slice.d"], "[Slice]\nAllowedCPUs=0-6\n")
        self.assertEqual(dropins["user.slice.d"], "[Slice]\nAllowedCPUs=0-6\n")
        self.assertEqual(dropins["init.scope.d"], "[Scope]\nAllowedCPUs=0-6\n")

    def test_a_busy_polling_strategy_gets_a_drop_in_for_its_core(self) -> None:
        binance = dict(self.BINANCE, busy_poll_cpu=7)
        config = self.config(
            {
                "cpu_count": 8,
                "isolated_cpus": [6, 7],
                "strategies": {"monte-strategy-example-00001.service": 6},
            },
            [binance],
        )
        self.assertEqual(self.errors(config), [])
        self.assertIn("\nAllowedCPUs=0-5,7\n", recorder_unit(config, config.recorders[0]))
        dropins = self.dropins(config)
        self.assertEqual(dropins["system.slice.d"], "[Slice]\nAllowedCPUs=0-5\n")
        self.assertEqual(
            dropins["monte-strategy-example-00001.service.d"],
            "[Service]\nSlice=monte-isolated.slice\nAllowedCPUs=0-6\n",
        )

    def test_each_isolated_core_has_exactly_one_owner(self) -> None:
        def errors_for(isolation, binance_cpu=None, okx_cpu=None) -> list[str]:
            binance = dict(self.BINANCE, busy_poll_cpu=binance_cpu)
            okx = dict(self.OKX, busy_poll_cpu=okx_cpu)
            return self.errors(self.config(isolation, [binance, okx]))

        def expect(errors: list[str], fragment: str) -> None:
            self.assertTrue(any(fragment in error for error in errors), (fragment, errors))

        expect(
            errors_for({"cpu_count": 8, "isolated_cpus": [7]}, 7, 7),
            "CPU 7 is given to more than one: recorder binance-perp, recorder okx-perp",
        )
        expect(
            errors_for(
                {
                    "cpu_count": 8,
                    "isolated_cpus": [7],
                    "strategies": {"monte-strategy-example-00001.service": 7},
                },
                7,
            ),
            "CPU 7 is given to more than one",
        )
        expect(errors_for({"cpu_count": 8, "isolated_cpus": [7]}, 6), "CPU 6 is not in")
        # An isolated core may have no owner: a spinning thread's SMT
        # sibling is kept idle that way.
        self.assertEqual(errors_for({"cpu_count": 8, "isolated_cpus": [6, 7]}, 7), [])
        expect(errors_for({"cpu_count": 8, "isolated_cpus": [8]}, 8), "not below cpu_count 8")
        expect(errors_for({"cpu_count": 1, "isolated_cpus": [0]}, 0), "no shared CPU")
        expect(errors_for(None, 7), "need cpu_isolation.isolated_cpus")
        expect(
            errors_for(
                {
                    "cpu_count": 8,
                    "isolated_cpus": [7],
                    "strategies": {"strategy-9.service": 7},
                }
            ),
            "is not a strategy unit",
        )

    def test_only_recorders_that_can_busy_poll_take_a_core_and_none_sets_it_by_hand(self) -> None:
        kuru2 = {
            "name": "kuru2",
            "binary": "kuru2_recorder",
            "busy_poll_cpu": 7,
            "instruments": [{"market_address": "0x" + "11" * 20}],
        }
        errors = self.errors(self.config({"cpu_count": 8, "isolated_cpus": [7]}, [kuru2]))
        self.assertTrue(any("kuru2_recorder cannot busy poll" in e for e in errors), errors)
        by_hand = dict(
            self.BINANCE,
            extra_env={"BINANCE_CATEGORY": "perp", "MARKET_DATA_PIN_CPU": "7"},
        )
        errors = self.errors(self.config(None, [by_hand]))
        self.assertTrue(any("sets MARKET_DATA_PIN_CPU" in e for e in errors), errors)

    def test_every_recorder_listed_as_busy_polling_reads_the_settings(self) -> None:
        from monte._recorder import recorder_names
        from monte.deployment.cpu_isolation import BUSY_POLL_RECORDERS
        from monte.deployment.recorded_instruments import NATIVE_ID_RECORDERS

        names = recorder_names(self.REPO_ROOT)
        self.assertEqual(set(names), set(NATIVE_ID_RECORDERS) | {"kuru_recorder"})
        on_the_feed_thread = {name for name, runtime in names.items() if runtime == "feed_thread"}
        self.assertEqual(on_the_feed_thread ^ BUSY_POLL_RECORDERS, set())

    def test_malformed_settings_are_refused_when_read(self) -> None:
        for bad in ("7", True, -1):
            with self.assertRaisesRegex(ValueError, "busy_poll_cpu"):
                self.config(None, [dict(self.BINANCE, busy_poll_cpu=bad)])
        for isolation, fragment in (
            ([7], "must be an object"),
            ({"cpu_count": 8, "isolated_cpus": [7], "pin": 1}, "unknown keys"),
            ({"isolated_cpus": [7]}, "cpu_count"),
            ({"cpu_count": 8, "isolated_cpus": "7"}, "isolated_cpus"),
            ({"cpu_count": 8, "isolated_cpus": [7], "strategies": ["x"]}, "strategies"),
        ):
            with self.assertRaisesRegex(ValueError, fragment):
                self.config(isolation)

    def test_cpu_lists_are_written_as_ranges(self) -> None:
        from monte.deployment.cpu_isolation import cpu_list

        self.assertEqual(cpu_list([0, 1, 2, 3, 4, 5, 7]), "0-5,7")
        self.assertEqual(cpu_list([3]), "3")
        self.assertEqual(cpu_list([5, 1, 2, 9, 10]), "1-2,5,9-10")
        self.assertEqual(cpu_list([]), "")


class ColosFileTests(unittest.TestCase):
    def write(self, text: str) -> Path:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "colos.csv"
        path.write_text(text, encoding="utf-8")
        return path

    def test_reads_each_colo_and_its_description(self) -> None:
        path = self.write(
            'colo_abbrev,description\nfal,"Falkenstein, Germany"\n\nnyc2,New York\n'
        )
        self.assertEqual(read_colos(path), {"fal": "Falkenstein, Germany", "nyc2": "New York"})

    def test_every_services_config_in_the_example_control_repo_validates(self) -> None:
        example = Path(__file__).resolve().parents[1] / "control-repo-example"
        configs = sorted(example.glob("deploy/hosts/*/production-services.json"))
        self.assertTrue(configs)
        for path in configs:
            with self.subTest(path=path.parent.name), patch.dict(
                os.environ, {"MONTE_CONTROL_REPO": str(example)}
            ), contextlib.redirect_stdout(io.StringIO()) as stdout:
                # The colos file comes from MONTE_CONTROL_REPO.
                rc = main(["validate", "--config", str(path), "--repo-root", "."])
                self.assertEqual(rc, 0, stdout.getvalue())

    def test_refuses_a_malformed_file(self) -> None:
        cases = {
            "colo,description\nfal,Falkenstein\n": "must start with the header",
            "colo_abbrev,description\n": "lists no colos",
            "colo_abbrev,description\nfal\n": "expected colo_abbrev,description",
            "colo_abbrev,description\nFAL,Falkenstein\n": "colo must be",
            "colo_abbrev,description\nfal,A\nfal,B\n": "listed twice",
        }
        for text, message in cases.items():
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, message):
                read_colos(self.write(text))

    def test_a_missing_file_says_how_to_create_it(self) -> None:
        with self.assertRaisesRegex(ValueError, "is missing: list a colo"):
            read_colos(Path("/nonexistent/colos.csv"))

    def test_the_services_config_must_name_listed_colos(self) -> None:
        path = self.write("colo_abbrev,description\nfal,Falkenstein\n")
        listed = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "fal"})
        self.assertEqual(colo_errors(listed, path), [])

        unlisted = DeploymentConfig.from_dict({"repo_path": "/srv/monte", "colo": "tko"})
        errors = colo_errors(unlisted, path)
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("colo: colo 'tko' is not in"), errors)

        stats = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/monte",
                "colo": "fal",
                "rclone_remote": "hetzner:bucket",
                "market_stats_job": {"enabled": True, "fetch": True, "colo": "tok"},
            }
        )
        self.assertTrue(colo_errors(stats, path)[0].startswith("market_stats_job.colo:"))

