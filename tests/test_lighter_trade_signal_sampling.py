"""Check which trade a Lighter sample sees when a socket read contains several trades."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).resolve().parent / "fixtures"


class LighterTradeSignalSamplingTests(unittest.TestCase):
    def test_lighter_batch_last_trade(self) -> None:
        instrument = "LIGHTER.BTCUSDCP"
        signals = [
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "trades.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[TradeSampler(instrument)],
                start_ts=1792981808000000000,
                end_ts=1792981810000000000,
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")})
            assert_matches_fixture(
                self, output.read_text(), FIXTURES / "lighter_btc_trades.csv", min_rows=2
            )
