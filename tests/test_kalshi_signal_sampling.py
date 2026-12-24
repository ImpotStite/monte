"""Kalshi signal sampling tests on reconstructed event and perp fixtures."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_book_and_trade_sampling

# 30-second reconstructed fixtures covering initial snapshot, signed delta
# L2 updates, and aggressor-side trades on both Kalshi Event and Perp feeds.
START_NS = 1797206400000000000
END_NS = 1797206430000000000


class KalshiSignalSamplingTests(unittest.TestCase):
    def test_kalshi_event_signal_sampling(self) -> None:
        assert_book_and_trade_sampling(
            self,
            instrument="KALSHI.KXBTC-26DEC31-T100000",
            start_ns=START_NS,
            end_ns=END_NS,
            fixture_name="kalshi_event_kxbtc_2026-12-14.csv",
            min_rows=10,
            min_trades=4,
        )

    def test_kalshi_perp_signal_sampling(self) -> None:
        assert_book_and_trade_sampling(
            self,
            instrument="KALSHI.PERP.XRPUSDP",
            start_ns=START_NS,
            end_ns=END_NS,
            fixture_name="kalshi_perp_xrpusdp_2026-12-14.csv",
            min_rows=10,
            min_trades=4,
        )


if __name__ == "__main__":
    unittest.main()
