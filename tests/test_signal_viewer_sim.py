from __future__ import annotations

from contextlib import redirect_stdout
import csv
from io import StringIO
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

from monte._cargo import SIGNAL_SAMPLING_BINARY_ENV
from monte.signal_sampling.signal_viewer_sim import (
    DEFAULT_CACHE_ROOT,
    _is_fill_row,
    build_simulation_viewer_request,
    focus_simulation_viewer_request,
    main,
    request_summary,
    simulation_action_rows,
    simulation_fill_rows,
    simulation_trace_cache_path,
)


class SignalViewerSimTests(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    SIM_RUN = REPO_ROOT / "tests/fixtures/simulations/kuru2_monusdc_20261204"

    def test_build_request_infers_simulation_viewer_inputs(self) -> None:
        with mock.patch.dict("os.environ", {SIGNAL_SAMPLING_BINARY_ENV: ""}):
            request = build_simulation_viewer_request(
                "kuru2_monusdc_20261204",
                repo_root=self.REPO_ROOT,
                prefer_prebuilt_binary=False,
            )

        self.assertEqual(request.run_dir, self.SIM_RUN)
        self.assertEqual(request.start, 1_796_396_400_000_000_000)
        self.assertEqual(request.end, 1_796_397_299_000_000_000)
        self.assertEqual(request.signal.id, "LinearCombination:839606388d1efa4e")
        self.assertEqual(request.traded_instrument, "KURU2.MONUSDC")
        self.assertEqual(
            request.viewer_instruments,
            (
                "KURU2.MONUSDC",
                "BINANCE.MONUSDTP",
                "BYBIT.MONUSDT",
                "BYBIT.MONUSDTP",
                "COINBASE.MONUSD",
            ),
        )
        self.assertEqual(
            request.actions_csv,
            self.SIM_RUN / "actions.csv",
        )
        self.assertEqual(
            request.market_data_root,
            self.REPO_ROOT / "tests/fixtures/market_data",
        )
        self.assertIsNone(request.binary_path)

    def test_request_accepts_instrument_override_and_printable_summary(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            viewer_instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
            start="2026-12-04T15:00:30Z",
            end="2026-12-04T15:01:00Z",
            prefer_prebuilt_binary=False,
        )

        self.assertEqual(request.viewer_instruments, ("KURU2.MONUSDC", "COINBASE.MONUSD"))
        self.assertEqual(request.start, "2026-12-04T15:00:30Z")
        self.assertEqual(request.end, "2026-12-04T15:01:00Z")
        summary = request_summary(request)
        self.assertEqual(summary["signal_id"], "LinearCombination:839606388d1efa4e")
        self.assertEqual(
            summary["viewer_instruments"],
            ["KURU2.MONUSDC", "COINBASE.MONUSD"],
        )

    def test_cache_path_changes_with_viewer_inputs(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )
        smaller = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            viewer_instruments=["KURU2.MONUSDC"],
            prefer_prebuilt_binary=False,
        )

        cache_path = simulation_trace_cache_path(request, cache_root=DEFAULT_CACHE_ROOT)
        smaller_path = simulation_trace_cache_path(smaller, cache_root=DEFAULT_CACHE_ROOT)

        self.assertEqual(cache_path.parent, self.REPO_ROOT / DEFAULT_CACHE_ROOT)
        self.assertNotEqual(cache_path, smaller_path)
        self.assertTrue(cache_path.name.startswith("kuru2_monusdc_20261204-"))
        self.assertTrue(cache_path.name.endswith(".trace.json"))

    def test_build_request_prefers_release_signal_sampling_over_debug(self) -> None:
        with TemporaryDirectory() as root:
            repo_root = Path(root)
            release = repo_root / "target/release/signal_sampling"
            debug = repo_root / "target/debug/signal_sampling"
            release.parent.mkdir(parents=True)
            debug.parent.mkdir(parents=True)
            release.write_text("#!/bin/sh\n", encoding="utf-8")
            debug.write_text("#!/bin/sh\n", encoding="utf-8")

            with mock.patch.dict("os.environ", {SIGNAL_SAMPLING_BINARY_ENV: ""}):
                request = build_simulation_viewer_request(
                    self.SIM_RUN,
                    repo_root=repo_root,
                )

        self.assertEqual(request.binary_path, release)

    def test_simulation_action_rows_list_actions_in_window(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        rows = simulation_action_rows(request, limit=2)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["timestamp_ns"], 1_796_396_400_000_000_000)
        self.assertEqual(rows[0]["timestamp_iso"], "2026-12-04T15:00:00.000000000Z")
        self.assertEqual(rows[0]["internal_order_id"], "1")
        self.assertEqual(rows[0]["action_type"], "submit")
        self.assertEqual(rows[0]["trigger_type"], "time_clock")
        self.assertEqual(rows[0]["side"], "buy")
        self.assertEqual(rows[1]["internal_order_id"], "2")
        self.assertEqual(rows[1]["side"], "sell")

    def test_simulation_fill_rows_skip_non_fill_responses(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        rows = simulation_fill_rows(request, limit=2)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["timestamp_ns"], 1_796_396_447_059_798_023)
        self.assertEqual(rows[0]["timestamp_iso"], "2026-12-04T15:00:47.059798023Z")
        self.assertEqual(rows[0]["response_type"], "fill")
        self.assertEqual(rows[0]["internal_order_id"], "203")
        self.assertEqual(rows[0]["fill_id"], "sim-fill-1")
        # A simulated fill has no transaction behind it.
        self.assertEqual(rows[0]["transaction_hash"], "")
        self.assertEqual(rows[1]["internal_order_id"], "228")

    def test_only_fills_are_listed_from_a_combined_responses_file(self) -> None:
        """Runs from before fills.csv have every response in responses.csv."""
        run = self.REPO_ROOT / "tests/fixtures/simulations/univ4_monusdc_500_2026-11-29_074510_080000"
        with (run / "responses.csv").open(encoding="utf-8") as handle:
            kinds = {row["response_type"] for row in csv.DictReader(handle) if not _is_fill_row(row)}
        self.assertEqual(kinds, {"accepted", "rejected", "cancel_accepted", "expired"})

    def test_list_fills_cli_prints_json_and_exits_without_server(self) -> None:
        buffer = StringIO()

        with redirect_stdout(buffer):
            exit_code = main(
                [
                    str(self.SIM_RUN),
                    "--list-fills",
                    "--list-limit",
                    "1",
                    "--list-json",
                    "--no-prebuilt-binary",
                ]
            )

        self.assertEqual(exit_code, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload["fills"]), 1)
        self.assertEqual(payload["fills"][0]["internal_order_id"], "203")
        self.assertNotIn("actions", payload)

    def test_focus_window_around_action_uses_original_start_as_warmup(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around_action="7",
            before="500ms",
            after="1s",
        )

        self.assertEqual(focused.start, 1_796_396_400_738_723_494)
        self.assertEqual(focused.end, 1_796_396_402_238_723_494)
        self.assertEqual(focused.init, request.start)

    def test_focus_window_around_fill_reads_responses_csv(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around_fill="203",
            before="1s",
            after="250ms",
        )

        self.assertEqual(focused.start, 1_796_396_446_059_798_023)
        self.assertEqual(focused.end, 1_796_396_447_309_798_023)
        self.assertEqual(focused.init, request.start)

    def _copied_run(self, root: Path, csvs: tuple[str, ...]) -> Path:
        """A copy of the fixture run, with every CSV on disk but a spec that
        names only ``csvs``, like a rerun into the directory of an earlier
        run that wrote more."""
        run = root / "run"
        shutil.copytree(self.SIM_RUN, run)
        spec_path = run / "simulation.json"
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        spec["output"] = {f"{name}_csv": str(run / f"{name}.csv") for name in csvs}
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        return run

    def test_request_reads_only_the_csvs_the_run_names(self) -> None:
        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ("actions", "fills"))
            request = build_simulation_viewer_request(
                run, repo_root=self.REPO_ROOT, prefer_prebuilt_binary=False
            )
            # The responses.csv beside the actions is not this run's.
            self.assertIsNone(request.responses_csv)
            self.assertEqual(request.fills_csv, run / "fills.csv")
            self.assertIsNone(request_summary(request)["responses_csv"])

        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ("responses", "fills"))
            request = build_simulation_viewer_request(
                run, repo_root=self.REPO_ROOT, prefer_prebuilt_binary=False
            )
            # Without actions, responses still come from the file it names.
            self.assertIsNone(request.actions_csv)
            self.assertEqual(request.responses_csv, run / "responses.csv")
            self.assertEqual(request.fills_csv, run / "fills.csv")
            self.assertTrue(simulation_fill_rows(request))

    def test_replay_uses_the_strategys_feed_settings(self) -> None:
        shown = {
            "COINBASE.MONUSD": {"max_book_depth_bps": 500},
            "KURU2.MONUSDC": {"archive_source": "external", "archive_channel": "bbo"},
        }
        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ())
            path = run / "strategy.json"
            strategy = json.loads(path.read_text())
            strategy["feed_settings"] = {**shown, "OKX.MONUSDT": {"max_book_depth_bps": 0}}
            path.write_text(json.dumps(strategy))
            with (
                mock.patch(
                    "monte.signal_sampling.signal_viewer._builder.build_viewer_trace",
                    side_effect=RuntimeError("stop"),
                ) as build,
                self.assertRaisesRegex(RuntimeError, "stop"),
            ):
                main([str(run), "--no-cache"])
        spec = build.call_args.kwargs["spec_payload"]
        self.assertEqual(spec["feed_settings"], shown)
        # The replay refuses settings for an instrument without a feed.
        self.assertLessEqual(shown.keys(), {feed["instrument"] for feed in spec["feeds"]})

    def test_cloud_fetch_reads_the_colo_it_is_given(self) -> None:
        sim_viewer = "monte.signal_sampling.signal_viewer_sim"
        with (
            mock.patch(f"{sim_viewer}.build_signal_viewer") as build,
            mock.patch(f"{sim_viewer}._block_until_interrupted"),
        ):
            main([str(self.SIM_RUN), "--no-cache", "--source-from-cloud", "--colo", "tok"])
        self.assertEqual(build.call_args.kwargs["colo"], "tok")
        self.assertEqual(build.call_args.kwargs["market_data_root"], Path("/data/market_data/tok"))

    def test_selected_colo_overrides_saved_tree_and_warns(self) -> None:
        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ("actions", "fills"))
            path = run / "simulation.json"
            spec = json.loads(path.read_text())
            spec["market_data_root"] = "/data/market_data/fal"
            path.write_text(json.dumps(spec))
            local = build_simulation_viewer_request(run)
            self.assertEqual(local.market_data_root, Path("/data/market_data/fal"))
            with self.assertWarnsRegex(UserWarning, "fal.*tok"):
                selected = build_simulation_viewer_request(run, colo="tok")
            summary = request_summary(selected)
            self.assertEqual(summary["colo"], "tok")
            self.assertEqual(summary["market_data_root"], "/data/market_data/tok")

    def test_explicit_market_data_root_must_match_selected_colo(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN, colo="tok", market_data_root="/custom/tok"
        )
        self.assertEqual(request.market_data_root, Path("/custom/tok"))
        with self.assertRaisesRegex(ValueError, "--market-data-root"):
            build_simulation_viewer_request(
                self.SIM_RUN, colo="tok", market_data_root="/custom/fal"
            )

    def test_relative_root_uses_callers_directory_for_replay_and_cache(self) -> None:
        def request_in(directory: Path):
            with mock.patch("os.getcwd", return_value=str(directory)):
                return build_simulation_viewer_request(
                    self.SIM_RUN, colo="tok", market_data_root="recordings/tok"
                )

        first = request_in(Path("/first"))
        second = request_in(Path("/second"))
        self.assertEqual(first.market_data_root, Path("/first/recordings/tok"))
        self.assertNotEqual(simulation_trace_cache_path(first), simulation_trace_cache_path(second))

    def test_switching_colos_does_not_serve_cached_trace(self) -> None:
        viewer = "monte.signal_sampling.signal_viewer_sim"
        with TemporaryDirectory() as root:
            fal = build_simulation_viewer_request(self.SIM_RUN, colo="fal")
            simulation_trace_cache_path(fal, cache_root=root).touch()
            args = [str(self.SIM_RUN), "--cache-root", root, "--source-from-cloud"]
            with (
                mock.patch(f"{viewer}.serve_signal_viewer_trace") as serve,
                mock.patch(f"{viewer}._block_until_interrupted"),
                mock.patch(f"{viewer}.build_signal_viewer", side_effect=RuntimeError("build")),
            ):
                main([*args, "--colo", "fal"])
                serve.assert_called_once()
                with self.assertRaisesRegex(RuntimeError, "build"):
                    main([*args, "--colo", "tok"])
                with self.assertRaisesRegex(ValueError, "--colo"):
                    main(args)

    def test_focus_window_accepts_iso_timestamp(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around="2026-12-04T15:00:30.123456789Z",
            before="100ms",
            after="100ms",
        )

        self.assertEqual(focused.start, 1_796_396_430_023_456_789)
        self.assertEqual(focused.end, 1_796_396_430_223_456_789)
        self.assertEqual(focused.init, request.start)


if __name__ == "__main__":
    unittest.main()
