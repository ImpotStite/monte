"""KuCoin spot and linear perpetual signal sampling tests on recorded data."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_trade_sampling

SPOT_START_NS = 1796659820788327667
SPOT_END_NS = 1796659886289426218
PERP_START_NS = 1796659820798898046
PERP_END_NS = 1796659886292832268


class KucoinSignalSamplingTests(unittest.TestCase):
    def test_kucoin_spot_btcusdt_signal_sampling(self) -> None:
        # Allow 4s warmup so the initial 500-level OBU snapshot seeds before the first sampled trade.
        assert_trade_sampling(
            self,
            "KUCOIN.BTCUSDT",
            SPOT_START_NS + 4_000_000_000,
            SPOT_END_NS,
            "kucoin_spot_btcusdt_2026-12-07.csv",
            init_ns=SPOT_START_NS,
        )

    def test_kucoin_perp_btcusdtp_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "KUCOIN.BTCUSDTP",
            PERP_START_NS,
            PERP_END_NS,
            "kucoin_perp_btcusdtp_2026-12-07.csv",
            init_ns=PERP_START_NS,
        )


if __name__ == "__main__":
    unittest.main()
