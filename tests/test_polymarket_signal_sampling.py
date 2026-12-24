"""Polymarket CLOB signal sampling tests on recorded data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

INSTRUMENT = "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172"
START_NS = 1796977860579569000
END_NS = 1796977890572629000


def _sample_trades(output_path: Path) -> str:
    signals = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
    ]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[TradeSampler(INSTRUMENT, intra_packet=True)],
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


class PolymarketSignalSamplingTests(unittest.TestCase):

    def test_polymarket_btcupdown5m_up_trade_signal_sampling(self) -> None:
        with TemporaryDirectory() as tmp:
            out1 = Path(tmp) / "run1.csv"
            out2 = Path(tmp) / "run2.csv"
            csv1 = _sample_trades(out1)
            csv2 = _sample_trades(out2)

        # Replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 80, f"{INSTRUMENT} needs >= 80 rows")

        has_buy = False
        has_sell = False
        for row in rows:
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            sq = float(row["trade_signed_quantity"])
            tp = float(row["trade_price"])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{INSTRUMENT} crossed/locked at {row['timestamp']}")
            self.assertLess(ap, 1.0)
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertGreater(tp, 0.0)
            self.assertLess(tp, 1.0)
            self.assertNotEqual(sq, 0.0)
            if sq > 0.0:
                has_buy = True
            else:
                has_sell = True
        self.assertTrue(has_buy, f"{INSTRUMENT} missing buy trades")
        self.assertTrue(has_sell, f"{INSTRUMENT} missing sell trades")

        assert_matches_fixture(
            self,
            csv1,
            FIXTURES_DIR / "polymarket_btcupdown5m_up_2026-12-11.csv",
            min_rows=80,
        )

    def test_polymarket_btcupdown5m_up_book_never_crosses_or_locks(self) -> None:
        signals = [
            BookField(INSTRUMENT, "bid", "price", 0),
            BookField(INSTRUMENT, "ask", "price", 0),
        ]
        with TemporaryDirectory() as tmp:
            out = Path(tmp) / "book.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[BookSampler(INSTRUMENT)],
                start_ts=START_NS,
                end_ts=END_NS,
                output_path=str(out),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
            )
            rows = list(csv.DictReader(out.read_text(encoding="utf-8").splitlines()))

        self.assertGreater(len(rows), 5_000)
        for row in rows:
            bp = float(row["best_bid_price_0"])
            ap = float(row["best_ask_price_0"])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{INSTRUMENT} crossed/locked at {row['timestamp']}")
            self.assertLess(ap, 1.0)


if __name__ == "__main__":
    unittest.main()
