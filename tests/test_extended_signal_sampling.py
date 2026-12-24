"""Extended perp and spot signal sampling tests on recorded live data."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_book_and_trade_sampling

# 105-second window from the 7-minute live 2026-12-11 recording covering initial
# snapshot, 1-minute periodic snapshot, 10 ms BBO merges, and 4 live trades.
PERP_START_NS = 1797032284000000000
PERP_END_NS = 1797032390000000000
SPOT_START_NS = 1797032284000000000
SPOT_END_NS = 1797032700000000000


class ExtendedSignalSamplingTests(unittest.TestCase):
    def test_extended_perp_btcusdcp_signal_sampling(self) -> None:
        assert_book_and_trade_sampling(
            self,
            "EXTENDED.BTCUSDCP",
            PERP_START_NS,
            PERP_END_NS,
            "extended_perp_btcusdcp_2026-12-11.csv",
            min_rows=200,
            min_trades=4,
        )

    def test_extended_spot_btcusdc_signal_sampling(self) -> None:
        assert_book_and_trade_sampling(
            self,
            "EXTENDED.BTCUSDC",
            SPOT_START_NS,
            SPOT_END_NS,
            "extended_spot_btcusdc_2026-12-11.csv",
            min_rows=10,
            min_trades=0,
        )


if __name__ == "__main__":
    unittest.main()
