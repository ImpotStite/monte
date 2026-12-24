"""QFEX signal sampling tests on recorded live data."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_book_and_trade_sampling

# 60-second live 2026-12-12 recording covering 500 ms 20-level snapshots and
# 3 real-time aggressor-side trades on QFEX.AAPLUSDP.
START_NS = 1797060278870000000
END_NS = 1797060338728378278


class QfexSignalSamplingTests(unittest.TestCase):
    def test_qfex_aaplusdp_signal_sampling(self) -> None:
        assert_book_and_trade_sampling(
            self,
            "QFEX.AAPLUSDP",
            START_NS,
            END_NS,
            "qfex_aaplusdp_2026-12-12.csv",
            min_rows=100,
            min_trades=3,
        )


if __name__ == "__main__":
    unittest.main()
