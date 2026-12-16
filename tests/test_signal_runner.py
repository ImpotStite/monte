from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_runner import (
    NatsSink,
    SignalOutput,
    SignalRunnerConfig,
    SignalRunnerFeedOverride,
    StdoutSink,
    TcpSink,
    UnixSink,
    run_signal_runner_binary,
)
from monte.signals import Cond, Constant, EMA, Invalid, LinearCombination, Midpoint, TimeClock


class SignalRunnerConfigTests(unittest.TestCase):
    def test_dependency_closure_and_feed_inference(self) -> None:
        btc_mid = Midpoint("BINANCE.BTCUSDT")
        okx_mid = Midpoint("OKX.BTCUSDTP")
        clock = TimeClock(0.5)
        btc_ema = EMA(btc_mid, clock, Constant(10.0))
        fair_value = LinearCombination(
            weights=[0.6, 0.4],
            signals=[btc_ema, okx_mid],
        )
        gated = Cond(btc_mid > Constant(0.0), fair_value, Invalid())

        config = SignalRunnerConfig(
            group="fair_values",
            outputs=[
                SignalOutput(
                    name="btc_fair_value",
                    signal=gated,
                    min_publish_interval_ms=25,
                    min_delta=0.05,
                ),
                SignalOutput(name="btc_ema", signal=btc_ema),
            ],
            sink=NatsSink(subject_prefix="signal"),
            max_book_depth_bps=250.0,
            stale_feed_age_seconds=15.0,
            max_feed_silence_seconds={"BINANCE.BTCUSDT": 20.0},
        )

        payload = config.to_dict()
        self.assertEqual(payload["group"], "fair_values")
        self.assertEqual(
            payload["feeds"],
            [
                {"instrument": "BINANCE.BTCUSDT"},
                {"instrument": "OKX.BTCUSDTP"},
            ],
        )
        signal_ids = [item["id"] for item in payload["signals"]]
        # Every transitive dependency is collected once, with no duplicates.
        self.assertEqual(len(signal_ids), len(set(signal_ids)))
        for required in (btc_mid, okx_mid, clock, btc_ema, fair_value, gated):
            self.assertIn(required.id, signal_ids)
        self.assertEqual(
            config.nats_subject("btc_fair_value"),
            "signal.fair_values.btc_fair_value",
        )

        # Deterministic JSON serialization.
        self.assertEqual(config.to_json(), config.to_json())

    def test_json_round_trip_preserves_structure_and_sinks(self) -> None:
        mid = Midpoint("BINANCE.ETHUSDT")
        shifted = mid + 1.5
        for sink in (
            NatsSink(),
            NatsSink(subject_prefix="prod.signals"),
            TcpSink("127.0.0.1:9100"),
            UnixSink("/tmp/monte-signals.sock"),
            StdoutSink(),
        ):
            with self.subTest(sink=sink):
                original = SignalRunnerConfig(
                    group="eth_signals",
                    outputs=[
                        SignalOutput(
                            name="eth_shifted",
                            signal=shifted,
                            min_publish_interval_ms=50,
                            min_delta=0.01,
                        )
                    ],
                    sink=sink,
                    onchain_blocks="proposed",
                    feed_settings={"BINANCE.ETHUSDT": {"max_book_depth_bps": 100.0}},
                    feed_overrides={
                        "BINANCE.ETHUSDT": SignalRunnerFeedOverride(
                            channel="bbo",
                            stale_age_seconds=5.0,
                            max_feed_silence_seconds=12.0,
                        )
                    },
                    stale_feed_age_seconds=20.0,
                )
                encoded = original.to_json()
                decoded = SignalRunnerConfig.from_json(encoded)
                self.assertEqual(decoded.to_dict(), original.to_dict())
                self.assertEqual(decoded.sink, sink)
                self.assertEqual(decoded.outputs[0].signal, shifted)
                self.assertEqual(
                    decoded.feed_overrides,
                    {
                        "BINANCE.ETHUSDT": SignalRunnerFeedOverride(
                            channel="bbo",
                            stale_age_seconds=5.0,
                            max_feed_silence_seconds=12.0,
                        )
                    },
                )

    def test_python_validation_rejects_invalid_inputs(self) -> None:
        mid = Midpoint("BINANCE.BTCUSDT")

        with self.assertRaises(ValueError):
            SignalRunnerConfig(group="bad.group", outputs=[SignalOutput("mid", mid)])
        with self.assertRaises(ValueError):
            SignalRunnerConfig(group="fv", outputs=[])
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="fv",
                outputs=[SignalOutput("dup", mid), SignalOutput("dup", mid)],
            )
        with self.assertRaises(ValueError):
            SignalOutput(name="bad*name", signal=mid)
        with self.assertRaises(ValueError):
            SignalOutput(name="mid", signal=mid, min_delta=0.0)
        with self.assertRaises(ValueError):
            SignalOutput(name="mid", signal=mid, min_delta=float("nan"))
        with self.assertRaises(ValueError):
            NatsSink(subject_prefix="signal.>")
        with self.assertRaises(ValueError):
            TcpSink("127.0.0.1:0")
        with self.assertRaises(ValueError):
            UnixSink("   ")
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(channel="bbo", subject="md.binance.btcusdt.bbo")
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(channel="BBO")
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(subject="md.binance.btcusdt.*")
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(stale_age_seconds=0.0)
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(max_feed_silence_seconds=0.0)
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(max_feed_silence_seconds=86_401.0)
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride(max_feed_silence_seconds=float("nan"))
        with self.assertRaises(ValueError):
            SignalRunnerFeedOverride.from_dict({"unknown": 1})
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="fv",
                outputs=[SignalOutput("mid", mid)],
                max_feed_silence_seconds={"BINANCE.BTCUSDT": 10.0},
                feed_overrides={
                    "BINANCE.BTCUSDT": SignalRunnerFeedOverride(max_feed_silence_seconds=20.0)
                },
            )
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="fv",
                outputs=[SignalOutput("mid", mid)],
                max_feed_silence_seconds={"BINANCE.BTCUSDT": 10.0},
                feed_overrides={
                    "BINANCE.BTCUSDT": SignalRunnerFeedOverride(max_feed_silence_seconds=10.0)
                },
            )

    def test_generated_json_validates_with_rust_binary(self) -> None:
        btc_mid = Midpoint("BINANCE.BTCUSDT")
        okx_mid = Midpoint("OKX.BTCUSDTP")
        clock = TimeClock(0.5)
        ema = EMA(btc_mid, clock, Constant(10.0))
        fv = LinearCombination(weights=[0.5, 0.5], signals=[ema, okx_mid])

        config = SignalRunnerConfig(
            group="fair_values",
            outputs=[
                SignalOutput(
                    name="btc_fv",
                    signal=fv,
                    min_publish_interval_ms=20,
                    min_delta=0.01,
                ),
                SignalOutput(name="btc_mid", signal=btc_mid),
            ],
            sink=NatsSink(subject_prefix="signal"),
            max_book_depth_bps=200.0,
            feed_overrides={
                "BINANCE.BTCUSDT": SignalRunnerFeedOverride(
                    channel="bbo",
                    stale_age_seconds=5.0,
                ),
                "OKX.BTCUSDTP": SignalRunnerFeedOverride(
                    max_feed_silence_seconds=45.0,
                ),
            },
            max_feed_silence_seconds={"BINANCE.BTCUSDT": 30.0},
            stale_feed_age_seconds=25.0,
        )

        output = config.validate_with_binary()
        self.assertIn("valid signal runner config", output)
        self.assertIn("group=fair_values", output)
        self.assertIn("outputs=2", output)
        self.assertIn("md.binance.btcusdt.bbo", output)

        # Rust binary rejects tampered JSON specifying max_feed_silence_seconds
        # in both top-level and feed_overrides for the same instrument.
        dup_silence_payload = config.to_dict()
        dup_silence_payload["feed_overrides"]["BINANCE.BTCUSDT"]["max_feed_silence_seconds"] = 30.0
        with TemporaryDirectory(prefix="monte-signal-runner-dup-") as tmpdir:
            dup_path = Path(tmpdir) / "dup.json"
            dup_path.write_text(json.dumps(dup_silence_payload), encoding="utf-8")
            completed = run_signal_runner_binary(dup_path, ["--validate-only"])
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("both", completed.stderr)

        # Rust binary rejects tampered JSON with unknown field / broken signal_id.
        bad_payload = config.to_dict()
        bad_payload["outputs"][0]["signal_id"] = "Midpoint:0000000000000000"
        with TemporaryDirectory(prefix="monte-signal-runner-bad-") as tmpdir:
            bad_path = Path(tmpdir) / "bad.json"
            bad_path.write_text(json.dumps(bad_payload), encoding="utf-8")
            completed = run_signal_runner_binary(bad_path, ["--validate-only"])
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("unknown output signal", completed.stderr)

    def test_python_validation_matches_rust_and_rejects_coercion(self) -> None:
        btc_mid = Midpoint(instrument="BINANCE.BTCUSDT")
        out = [SignalOutput(name="btc_mid", signal=btc_mid)]

        # Channel name must match Rust [a-z0-9_] without hyphens or leading/trailing '_'.
        for bad_channel in ("bbo-1", "_bbo", "bbo_", "BBO"):
            with self.assertRaises(ValueError):
                SignalRunnerFeedOverride(channel=bad_channel)

        # Bare string subjects/feeds and empty subject tokens must raise ValueError.
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="g",
                outputs=out,
                sink=StdoutSink(),
                subjects="md.binance.btcusdt.default",  # type: ignore[arg-type]
            )
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="g",
                outputs=out,
                sink=StdoutSink(),
                subjects=["md..default"],
            )
        with self.assertRaises(ValueError):
            SignalRunnerConfig(
                group="g",
                outputs=out,
                sink=StdoutSink(),
                feeds="BINANCE.BTCUSDT",  # type: ignore[arg-type]
            )

        # from_dict must reject booleans/strings in numeric/string fields without coercing.
        base = SignalRunnerConfig(group="g", outputs=out, sink=StdoutSink()).to_dict()

        bad_silence = dict(base, max_feed_silence_seconds={"BINANCE.BTCUSDT": True})
        with self.assertRaises(ValueError):
            SignalRunnerConfig.from_dict(bad_silence)

        bad_group = dict(base, group=123)
        with self.assertRaises(ValueError):
            SignalRunnerConfig.from_dict(bad_group)

        bad_sink = dict(base, sink={"type": "unix", "path": None})
        with self.assertRaises(ValueError):
            SignalRunnerConfig.from_dict(bad_sink)


if __name__ == "__main__":
    unittest.main()
