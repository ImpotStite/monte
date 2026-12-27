"""Bitget spot and USDT perpetual signal sampling tests on recorded data."""

from __future__ import annotations

import unittest

from tests.signal_sampling_fixture import trades_lead
from tests.venue_sampling import assert_trade_sampling

SPOT_START_NS = 1796658488931365676
SPOT_END_NS = 1796658554642937327
PERP_START_NS = 1796658488505544909
PERP_END_NS = 1796658554081601217


class BitgetSignalSamplingTests(unittest.TestCase):
    def test_bitget_spot_btcusdt_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "BITGET.BTCUSDT",
            SPOT_START_NS,
            SPOT_END_NS,
            "bitget_spot_btcusdt_2026-12-07.csv",
            feed_settings=trades_lead("BITGET.BTCUSDT"),
        )

    def test_bitget_perp_btcusdtp_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "BITGET.BTCUSDTP",
            PERP_START_NS,
            PERP_END_NS,
            "bitget_perp_btcusdtp_2026-12-07.csv",
            feed_settings=trades_lead("BITGET.BTCUSDTP"),
        )


if __name__ == "__main__":
    unittest.main()
