"""Check every clocked trade against a freshly sorted reference window."""
import csv
from pathlib import Path
from statistics import quantiles
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import RollingRank, deserialize_signal_closure
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, book_level_fields, trade_fields

INSTRUMENT = "BINANCE.MONUSDTP"
SIZE, PRICE = trade_fields(INSTRUMENT)
WINDOW = 20
OUTPUTS = {
    name: RollingRank(SIZE, PRICE, WINDOW, name)
    for name in ("rank", "q25", "median", "q75", "iqr", "scaled")
}


class RollingRankTests(unittest.TestCase):
    def test_config(self):
        rank = RollingRank(SIZE, PRICE, WINDOW)
        self.assertEqual(rank.id, OUTPUTS["rank"].id)
        self.assertEqual(len({signal.id for signal in OUTPUTS.values()}), 6)
        self.assertNotEqual(rank.id, RollingRank(SIZE, PRICE, WINDOW + 1).id)
        graph = deserialize_signal_closure([s.to_json() for s in rank.closure()])
        self.assertEqual(graph[rank.id], rank)
        self.assertEqual(graph[rank.id].required_instruments, {INSTRUMENT})
        for window in (1, -1, 2.5, True):
            with self.assertRaisesRegex(ValueError, "window"):
                RollingRank(SIZE, PRICE, window)
        with self.assertRaisesRegex(ValueError, "output"):
            RollingRank(SIZE, PRICE, WINDOW, "mean")

    def test_min_periods_config(self):
        rank = OUTPUTS["rank"]
        self.assertNotIn("min_periods", rank.params)
        self.assertEqual(rank.min_periods, WINDOW)
        for threshold in (None, WINDOW):
            self.assertEqual(RollingRank(SIZE, PRICE, WINDOW, min_periods=threshold).id, rank.id)
        early = RollingRank(SIZE, PRICE, WINDOW, min_periods=2)
        self.assertNotEqual(early.id, rank.id)
        graph = deserialize_signal_closure([s.to_json() for s in early.closure()])
        self.assertEqual(graph[early.id].min_periods, 2)
        for invalid in (0, 1, WINDOW + 1, 2.5, True, "2"):
            with self.assertRaisesRegex(ValueError, "min_periods"):
                RollingRank(SIZE, PRICE, WINDOW, min_periods=invalid)

    def replay(self, *outputs):
        fields = [*book_level_fields(INSTRUMENT), SIZE, PRICE, *outputs]
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[TradeSampler(INSTRUMENT, intra_packet=True)],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                feed_settings=trades_lead(INSTRUMENT),
                output_path=str(path),
                output_format="csv",
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT})
            return path.read_text()

    def test_sampling(self):
        samples = self.replay(*OUTPUTS.values())
        assert_matches_fixture(self, samples, FIXTURES_DIR / "binance_perp_monusdt_rolling_rank.csv")
        self.check_outputs(list(csv.DictReader(samples.splitlines())), OUTPUTS, WINDOW)

    def test_early_and_full_outputs_share_the_same_trade_stream(self):
        early = {
            name: RollingRank(SIZE, PRICE, WINDOW, name, min_periods=3)
            for name in OUTPUTS
        }
        samples = self.replay(*early.values(), *OUTPUTS.values())
        rows = list(csv.DictReader(samples.splitlines()))
        self.check_outputs(rows, early, 3)
        self.check_outputs(rows, OUTPUTS, WINDOW)

    def check_outputs(self, rows, outputs, threshold):
        self.assertGreaterEqual(len(rows), 200)
        history = []
        for row in rows:
            x = float(row["trade_signed_quantity"])
            history.append(x)
            values = {name: row[s.id] for name, s in outputs.items()}
            if len(history) < threshold:
                self.assertFalse(any(values.values()))
                continue
            window = history[-WINDOW:]
            low, middle, high = quantiles(window, method="inclusive")
            width = high - low
            rank = sum((v < x) + 0.5 * (v == x) for v in window[:-1]) / (len(window) - 1)
            expected = dict(rank=rank, q25=low, median=middle, q75=high, iqr=width,
                            scaled=(x - middle) / width if width else None)
            for name, value in expected.items():
                if value is None:
                    self.assertEqual(values[name], "")
                else:
                    self.assertAlmostEqual(float(values[name]), value, delta=1e-6)
