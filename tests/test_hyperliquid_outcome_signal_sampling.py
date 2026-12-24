"""Hyperliquid HIP-4 outcome market signal sampling tests on recorded data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
)
from monte.signals import Microprice, Midpoint
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

INSTRUMENT = "HYPERLIQUID.OUTCOME.71338_YES"
START_NS = 1797234783220817293
END_NS = 1797234798513257257


MIDPOINT = Midpoint(INSTRUMENT)
MICROPRICE = Microprice(INSTRUMENT, exclude_own_orders=True)


def _sample_book(output_path: Path) -> str:
    signals = [
        *book_level_fields(INSTRUMENT),
        MIDPOINT,
        MICROPRICE,
    ]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[BookSampler(INSTRUMENT)],
        start_ts=START_NS,
        end_ts=END_NS,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    return output_path.read_text(encoding="utf-8")


class HyperliquidOutcomeSignalSamplingTests(unittest.TestCase):

    def test_hyperliquid_hip4_outcome_book_signal_sampling(self) -> None:
        with TemporaryDirectory() as tmp:
            out1 = Path(tmp) / "run1.csv"
            out2 = Path(tmp) / "run2.csv"
            csv1 = _sample_book(out1)
            csv2 = _sample_book(out2)

        # Replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 20, f"{INSTRUMENT} needs >= 20 rows")

        prev_ts = 0
        for row in rows:
            ts = int(row["timestamp"])
            self.assertGreaterEqual(ts, prev_ts)
            prev_ts = ts
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            mid = float(row[MIDPOINT.id])
            micro = float(row[MICROPRICE.id])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{INSTRUMENT} crossed/locked at {ts}")
            self.assertLess(ap, 1.0)
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertEqual(bq, round(bq), "HIP-4 shares must be whole numbers")
            self.assertEqual(aq, round(aq), "HIP-4 shares must be whole numbers")
            self.assertGreater(mid, bp)
            self.assertLess(mid, ap)
            self.assertGreater(micro, bp)
            self.assertLess(micro, ap)

        assert_matches_fixture(
            self,
            csv1,
            FIXTURES_DIR / "hyperliquid_outcome_71338_yes_2026-12-14.csv",
            min_rows=20,
        )


if __name__ == "__main__":
    unittest.main()
