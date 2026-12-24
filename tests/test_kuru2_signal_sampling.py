"""Real KURU2 MON/USDC data from the busiest ten minutes of 2026-10-19 UTC.

The archive is the writer's own output for the 14:45 window, from a backfill
that started at the markets' deployment; its last snapshot matched the chain's
`getL2Book` exactly.
"""
import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, SignalSampling, ClockSampler, SignalSamplingSpec, TradeSampler,
)
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "kuru2_monusdc_2026-10-19_144700_145700"
INSTRUMENT = "KURU2.MONUSDC"
QUOTE_FIELDS = ("best_bid_price_0", "best_bid_quantity_0", "best_ask_quantity_0", "best_ask_price_0")


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            ClockSampler(interval_ms=1000),
            BookSampler(instrument=INSTRUMENT, bbo_price_only=True),
            BookSampler(instrument=INSTRUMENT, bbo_quantity_only=True),
            TradeSampler(instrument=INSTRUMENT),
        ],
        start_ts="2026-10-19T14:47:00 GMT",
        end_ts="2026-10-19T14:57:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class Kuru2SignalSamplingTests(unittest.TestCase):
    def test_monusdc_bbo_and_trades_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={
                    "MARKET_DATA_ROOT": FIXTURES / "market_data",
                },
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_book_and_trade_invariants(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)
        quotes = [tuple(row[name] for name in QUOTE_FIELDS) for row in rows]
        # Seeded from the 14:47 snapshot, so the book is never empty or crossed.
        self.assertTrue(all(all(quote) for quote in quotes))
        self.assertTrue(all(float(bid) < float(ask) for bid, _, _, ask in quotes))
        # Prices sit on the 0.000001 tick.
        for bid, _, _, ask in quotes:
            for price in (bid, ask):
                self.assertAlmostEqual(float(price) * 1e6, round(float(price) * 1e6), places=6)
        # The window holds 32 maker fills at 26 timestamps; fills sharing a
        # timestamp form one trade sample, showing the last fill.
        trades = [row for row in rows if float(row["trade_signed_quantity"]) != 0]
        self.assertEqual(len(trades), 26)
        self.assertEqual(sum(float(row["trade_signed_quantity"]) > 0 for row in trades), 6)
        # A buy lifts at or above the ask in force just before; a sell hits
        # at or below the bid.
        for before, row in zip(rows, rows[1:]):
            quantity = float(row["trade_signed_quantity"])
            if quantity > 0:
                self.assertGreaterEqual(float(row["trade_price"]), float(before["best_ask_price_0"]))
            elif quantity < 0:
                self.assertLessEqual(float(row["trade_price"]), float(before["best_bid_price_0"]))


if __name__ == "__main__":
    unittest.main()
