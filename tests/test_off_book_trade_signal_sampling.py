"""Sample passive-flow Signals across real off-book trades.

Bybit's and KuCoin's recorded depth leaves out Retail Price Improvement (RPI)
orders, but their trade streams still report the fills and flag them.
"""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookActivityImpulse, PassiveOFIImpulse
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, book_level_fields, trade_fields


class OffBookTradeSignalSamplingTests(unittest.TestCase):
    def check(self, instrument, init_ts, start_ts, end_ts, fixture, min_rows) -> None:
        ofi = PassiveOFIImpulse(instrument, levels=3, unit="base")
        cancel = PassiveOFIImpulse(instrument, levels=3, unit="base", component="cancel")
        activity = BookActivityImpulse(instrument, levels=3, unit="base")
        fields = [
            *book_level_fields(instrument), *trade_fields(instrument), ofi, cancel, activity,
        ]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[TradeSampler(instrument, intra_packet=True)],
                init_ts=init_ts,
                start_ts=start_ts,
                end_ts=end_ts,
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
            )
            produced = output.read_text()
        assert_matches_fixture(self, produced, FIXTURES_DIR / fixture, min_rows=min_rows)

    def test_bybit(self) -> None:
        # 14 RPI trades among 1,305.
        self.check(
            "BYBIT.MONUSDTP",
            "2026-06-28T14:46:00 GMT",
            "2026-06-28T14:50:00 GMT",
            "2026-06-28T15:30:00 GMT",
            "bybit_perp_monusdt_off_book_trades_2026-06-28_145000_153000.csv",
            min_rows=1000,
        )

    def test_kucoin(self) -> None:
        # Most KuCoin futures trades in this quiet window are RPI: 91 of the
        # 118 recorded.
        self.check(
            "KUCOIN.XRPUSDTP",
            1798352202396166280,
            1798352203500000000,
            1798352352422315933,
            "kucoin_perp_xrpusdt_off_book_trades_2026-12-27.csv",
            min_rows=100,
        )


if __name__ == "__main__":
    unittest.main()
