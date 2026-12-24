"""Crypto.com (CDC) spot and perpetual signal sampling tests on recorded data."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_trade_sampling

SPOT_START_NS = 1796663036281131830
SPOT_END_NS = 1796663147969886169
PERP_START_NS = 1796663036281131830
PERP_END_NS = 1796663147978478645


class CdcSignalSamplingTests(unittest.TestCase):
    def test_cdc_spot_btcusd_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "CDC.BTCUSD",
            SPOT_START_NS,
            SPOT_END_NS,
            "cdc_spot_btcusd_2026-12-07.csv",
            intra_packet=True,
        )

    def test_cdc_perp_btcusdp_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "CDC.BTCUSDP",
            PERP_START_NS,
            PERP_END_NS,
            "cdc_perp_btcusdp_2026-12-07.csv",
            intra_packet=True,
        )


if __name__ == "__main__":
    unittest.main()
