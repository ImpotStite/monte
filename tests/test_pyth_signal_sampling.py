"""Pyth Pro signal sampling tests on synthetic segments.

The segments are synthetic, from
`tests/fixtures/market_data/pyth/generate_synthetic.py`: a gold-like feed
(`PYTH.METAL.XAUUSD`) and an equity-like feed (`PYTH.EQUITY.US.SPYUSD`) over
90 seconds around the US equity close, split at the 21:00 UTC segment
boundary.
"""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
from monte.signals import Microprice, Midpoint
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

START_NS = 1795467540000000000  # 2026-11-23T20:59:00Z
CLOSE_NS = 1795467600000000000  # 2026-11-23T21:00:00Z
END_NS = 1795467630000000000  # 2026-11-23T21:00:30Z
TICK_NS = 200_000_000
NOMINAL_QUANTITY = 1.0


def _sample(instrument: str, output_path: Path) -> str:
    signals = [
        *book_level_fields(instrument),
        Midpoint(instrument),
        Microprice(instrument, exclude_own_orders=True),
    ]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[BookSampler(instrument=instrument, intra_packet=True)],
        start_ts=START_NS,
        end_ts=END_NS,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)})
    return output_path.read_text(encoding="utf-8")


def _is_empty(row: dict[str, str]) -> bool:
    """Whether the sample saw an empty book: no level on either side."""
    return row["best_bid_price_0"] == "" and row["best_ask_price_0"] == ""


class PythSignalSamplingTests(unittest.TestCase):
    def _sample_twice(self, instrument: str) -> tuple[str, list[dict[str, str]]]:
        with TemporaryDirectory() as tmp:
            first = _sample(instrument, Path(tmp) / "run1.csv")
            second = _sample(instrument, Path(tmp) / "run2.csv")
        # Replay must be byte-for-byte deterministic.
        self.assertEqual(first, second)
        return first, list(csv.DictReader(first.splitlines()))

    def _assert_top_of_book_image(self, rows: list[dict[str, str]]) -> None:
        for row in rows:
            if _is_empty(row):
                continue
            bid = float(row["best_bid_price_0"])
            ask = float(row["best_ask_price_0"])
            self.assertLess(bid, ask, row)
            # Pyth publishes no size: both sides carry the nominal quantity,
            # so the microprice is the midpoint.
            self.assertEqual(float(row["best_bid_quantity_0"]), NOMINAL_QUANTITY, row)
            self.assertEqual(float(row["best_ask_quantity_0"]), NOMINAL_QUANTITY, row)

    def test_gold_samples_once_per_fresh_quote_and_clears_its_book_in_its_daily_break(
        self,
    ) -> None:
        produced, rows = self._sample_twice("PYTH.METAL.XAUUSD")
        open_ticks = (CLOSE_NS - START_NS) // TICK_NS
        times = [int(row["timestamp"]) for row in rows]
        # Carried-forward ticks add nothing, so there are fewer samples than
        # ticks; a fresh quote on most ticks still gives most of them.
        self.assertLess(len(rows), open_ticks)
        self.assertGreaterEqual(len(rows), 200)
        # From 21:00 the synthetic market is closed (a daily break moved to
        # the equity close to keep the fixture short): its first closed tick
        # clears the book, so a strategy holds rather than act on the last
        # price, and the ticks carried forward after it add nothing.
        open_times = [ts for ts in times if ts < CLOSE_NS]
        self.assertEqual(times[len(open_times):], [CLOSE_NS], times[-3:])
        self.assertTrue(_is_empty(rows[-1]), rows[-1])
        self.assertFalse(any(_is_empty(row) for row in rows[:-1]))
        self._assert_top_of_book_image(rows)
        assert_matches_fixture(
            self,
            produced,
            FIXTURES_DIR / "pyth_metal_xauusd_bbo_2026-11-23_205900_210030.csv",
        )

    def test_an_equity_slows_after_the_close_and_a_crossed_quote_empties_its_book(
        self,
    ) -> None:
        produced, rows = self._sample_twice("PYTH.EQUITY.US.SPYUSD")
        self.assertGreaterEqual(len(rows), 200)
        times = [int(row["timestamp"]) for row in rows]
        before = sum(1 for ts in times if ts < CLOSE_NS)
        after = sum(1 for ts in times if ts >= CLOSE_NS)
        # Fewer fresh quotes after the close, when most ticks carry forward.
        self.assertGreater(before, 2 * after)
        self.assertGreater(after, 0)
        # The crossed quote empties the book until the next fresh quote.
        empty = [row for row in rows if _is_empty(row)]
        self.assertEqual(len(empty), 1, empty)
        self.assertLess(int(empty[0]["timestamp"]), CLOSE_NS)
        self._assert_top_of_book_image(rows)
        assert_matches_fixture(
            self,
            produced,
            FIXTURES_DIR / "pyth_equity_us_spyusd_bbo_2026-11-23_205900_210030.csv",
        )


if __name__ == "__main__":
    unittest.main()
