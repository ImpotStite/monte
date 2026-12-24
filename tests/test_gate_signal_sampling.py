"""Gate (gate.io) spot and USDT perpetual signal sampling tests on recorded data."""

from __future__ import annotations

import unittest

from tests.venue_sampling import assert_trade_sampling

SPOT_START_NS = 1796598479035496917
SPOT_END_NS = 1796598544646882653
PERP_START_NS = 1796598479855135089
PERP_END_NS = 1796598545484269590


class GateSignalSamplingTests(unittest.TestCase):
    def test_gate_spot_btcusdt_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "GATE.BTCUSDT",
            SPOT_START_NS,
            SPOT_END_NS,
            "gate_spot_btcusdt_2026-12-06.csv",
        )

    def test_gate_perp_btcusdtp_signal_sampling(self) -> None:
        assert_trade_sampling(
            self,
            "GATE.BTCUSDTP",
            PERP_START_NS,
            PERP_END_NS,
            "gate_perp_btcusdtp_2026-12-06.csv",
        )


if __name__ == "__main__":
    unittest.main()
