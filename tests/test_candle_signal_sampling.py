"""Sample 200 synthetic one-minute candles and check each field at the close."""

import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.candles import CandleSimulation, replay_candles
from monte.signals import (
    AggressorTradeImpulse,
    CandleField,
    Cond,
    Constant,
    EMA,
    ExternalScalar,
    Hold,
    Invalid,
    Midpoint,
    Now,
    PreviousPacket,
    TimeClock,
    deserialize_signal,
)
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).parent / "fixtures"
STEM = "binance_spot_btcusdt_candle_field_2024-01-01_000000_032000"
INSTRUMENT = "BINANCE.BTCUSDT"
START_NS = 1_704_067_200_000_000_000  # 2024-01-01 00:00 UTC
MINUTE_NS = 60_000_000_000


def synthetic_series(directory):
    path = Path(directory) / "candles.jsonl"
    header = dict(instrument=INSTRUMENT, interval_ns=MINUTE_NS, start_ns=START_NS, end_ns=START_NS + 200 * MINUTE_NS)
    with path.open("w") as output:
        print(json.dumps(header), file=output)
        for i in range(200):
            start_ns = START_NS + i * MINUTE_NS
            price = 100 + (i * 7 % 19) / 4
            close = price + (i % 5 - 2) / 4
            candle = dict(start_ns=start_ns, open=price, high=price + 1, low=price - 1, close=close, volume=i % 17 + 1)
            print(json.dumps(candle), file=output)
    return path


class CandleSignalSamplingTests(unittest.TestCase):
    def test_closed_candles(self):
        fields = {name: CandleField(INSTRUMENT, name) for name in ("open", "high", "low", "close", "volume")}
        close = fields["close"]
        self.assertEqual(deserialize_signal(close.id, [close.to_json()]), close)
        self.assertEqual(close.required_instruments, {INSTRUMENT})
        clock = TimeClock(60)
        ema = EMA(close, clock, Constant(3))
        # The prior sample must survive the clock resetting after each row.
        previous_close = PreviousPacket(Cond(clock, close, Invalid()))
        outputs = dict(fields, now=Now(), previous=previous_close, ema=ema)
        with TemporaryDirectory() as tmp:
            series = synthetic_series(tmp)
            header, *candles = map(json.loads, series.read_text().splitlines())
            result = replay_candles(series, Path(tmp) / "samples.csv", outputs=outputs)
            produced = result.read_text()
        rows = list(csv.DictReader(produced.splitlines()))
        previous = average = None
        for row, candle in zip(rows, candles, strict=True):
            self.assertEqual(int(row["end_ns"]), candle["start_ns"] + header["interval_ns"])
            self.assertEqual(row["now"], row["end_ns"])
            for field in fields:
                self.assertAlmostEqual(float(row[field]), candle[field], places=9)
            if previous is None:
                self.assertEqual(row["previous"], "")
                average = candle["close"]
            else:
                self.assertAlmostEqual(float(row["previous"]), previous, places=9)
                average = (average + candle["close"]) / 2
            self.assertAlmostEqual(float(row["ema"]), average, places=9)
            previous = candle["close"]
        assert_matches_fixture(self, produced, FIXTURES / f"{STEM}.csv", min_rows=200)

    def test_no_lookahead_and_repeated_close(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "candles.jsonl"
            header = dict(instrument=INSTRUMENT, start_ns=0, end_ns=3_000_000_000, interval_ns=1_000_000_000)
            candles = [
                dict(start_ns=i * 1_000_000_000, open=o, high=max(o, c), low=min(o, c), close=c, volume=10)
                for i, (o, c) in enumerate([(10, 12), (20, 18), (30, 18)])
            ]
            close = CandleField(INSTRUMENT, "close")
            clock = TimeClock(1)
            held_change = Hold(close - PreviousPacket(close), clock * (close > 15))

            def run():
                path.write_text("".join(json.dumps(row) + "\n" for row in [header, *candles]))
                output = replay_candles(
                    path,
                    Path(tmp) / "result.csv",
                    outputs={"ema": EMA(close, clock, Constant(3)), "held_change": held_change},
                    simulation=CandleSimulation(close > 15, 10, 5, 0.1),
                )
                return list(csv.DictReader(output.read_text().splitlines()))

            first, second, third = run()
            self.assertEqual([row["fill_price"] for row in (first, second)], ["", ""])
            self.assertEqual(second["target_position"], "1")
            self.assertAlmostEqual(float(third["fill_price"]), 30.03)
            self.assertAlmostEqual(float(third["quote_pnl"]), 18 - 30.03 - 30.03 * 0.0005)
            self.assertEqual(float(third["ema"]), 16.5)
            candles[2].update(close=1, low=1, high=1000, volume=10000)
            changed = run()
            self.assertEqual(changed[:2], [first, second])
            self.assertEqual(changed[2]["fill_price"], third["fill_price"])
            self.assertEqual(changed[2]["fill_quantity"], third["fill_quantity"])
            # Only the second close triggers Hold in the changed series.
            self.assertEqual([row["held_change"] for row in changed], ["", "6", "6"])

    def test_rejects_wrong_inputs_without_publishing_partial_results(self):
        with TemporaryDirectory() as tmp:
            series = synthetic_series(tmp)
            out = Path(tmp) / "out.csv"
            out.write_text("previous")
            for signal in (
                Midpoint(INSTRUMENT),
                AggressorTradeImpulse(INSTRUMENT, "count"),
                CandleField("OKX.BTCUSDT", "close"),
                ExternalScalar(INSTRUMENT, key="fair_value"),
                TimeClock(1),
            ):
                with self.assertRaisesRegex(RuntimeError, "unavailable"):
                    replay_candles(series, out, outputs={"sample": signal})
            path = Path(tmp) / "truncated.jsonl"
            path.write_text("\n".join(series.read_text().splitlines()[:-1]))
            with self.assertRaisesRegex(RuntimeError, "missing candle"):
                replay_candles(path, out, outputs={"sample": Now()})
            self.assertEqual(out.read_text(), "previous")

    def test_simulation_only_and_python_validation(self):
        with TemporaryDirectory() as tmp:
            series = synthetic_series(tmp)
            out = Path(tmp) / "sim_only.csv"
            with self.assertRaisesRegex(ValueError, "different files"):
                replay_candles(series, series, outputs={"now": Now()})
            with self.assertRaisesRegex(ValueError, "outputs or a simulation"):
                replay_candles(series, out)
            result = replay_candles(series, out, simulation=CandleSimulation(Constant(1), 0, 0, 1))
            rows = list(csv.DictReader(result.read_text().splitlines()))
            self.assertEqual(len(rows), 200)
            self.assertEqual(
                list(rows[0].keys()),
                [
                    "end_ns",
                    "target_position",
                    "fill_quantity",
                    "fill_price",
                    "fee_quote",
                    "slippage_quote",
                    "position",
                    "quote_pnl",
                ],
            )
            self.assertEqual(rows[0]["fill_price"], "")
            self.assertEqual(float(rows[1]["fill_quantity"]), 1.0)


if __name__ == "__main__":
    unittest.main()
