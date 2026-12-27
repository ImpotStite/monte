"""Sample passive-flow Signals across real Bybit off-book trades.

Bybit's recorded depth leaves out Retail Price Improvement (RPI) orders, but
its trade stream still reports their fills and flags them. This window holds
14 of them among ordinary trades.
"""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookActivityImpulse, PassiveOFIImpulse
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, book_level_fields, trade_fields

INSTRUMENT = "BYBIT.MONUSDTP"
FIXTURE = FIXTURES_DIR / "bybit_perp_monusdt_off_book_trades_2026-06-28_145000_153000.csv"


class OffBookTradeSignalSamplingTests(unittest.TestCase):
    def test_passive_flow_across_rpi_trades(self) -> None:
        ofi = PassiveOFIImpulse(INSTRUMENT, levels=3, unit="base")
        cancel = PassiveOFIImpulse(INSTRUMENT, levels=3, unit="base", component="cancel")
        activity = BookActivityImpulse(INSTRUMENT, levels=3, unit="base")
        fields = [
            *book_level_fields(INSTRUMENT), *trade_fields(INSTRUMENT), ofi, cancel, activity,
        ]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[TradeSampler(INSTRUMENT, intra_packet=True)],
                init_ts="2026-06-28T14:46:00 GMT",
                start_ts="2026-06-28T14:50:00 GMT",
                end_ts="2026-06-28T15:30:00 GMT",
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
            )
            produced = output.read_text()
        assert_matches_fixture(self, produced, FIXTURE, min_rows=1000)


if __name__ == "__main__":
    unittest.main()
