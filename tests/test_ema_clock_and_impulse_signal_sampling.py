"""Sample EMA-family signals under validity-only clocks and impulse inputs.

Uses synthetic Hyperliquid MON perpetual data (`BookSampler` + `TradeSampler`,
238 rows) where trade packets do not emit synthetic book updates:

1. A validity-toggling clock (`Cond(TradeAttrImpulse(signed_quantity) != 0,
   Constant(1.0), Invalid())`) driving `EMA`, `WeightedEMA`, and
   `BollingerBand` on `Microprice` (in ticks). After the first trade, each
   later trade flips the clock from invalid to valid with the same value
   (`1.0`), exercising validity-only clock ticks.
2. A persistent clock (`Constant(1.0)`) with an impulse input
   (`TradeAttrImpulse(signed_quantity)`) driving `EMA`, `WeightedEMA`,
   `VolumeClockedEMA`, and `BollingerBand`, exercising after-packet impulse
   cleanup between trade rows and subsequent book rows.
"""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import (
    BollingerBand, BookField, Cond, Constant, EMA, Expression, Invalid,
    Microprice, TradeAttrImpulse, VolumeClockedEMA, WeightedEMA,
)
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "hyperliquid_perp_monusdcp_ema_clock_and_impulse_2026-06-02_165726_165842"
INSTRUMENT = "HYPERLIQUID.MONUSDCP"
TICKS = 1_000_000

BID = BookField(INSTRUMENT, "bid", "price", 0)
BID_QUANTITY = BookField(INSTRUMENT, "bid", "quantity", 0)
ASK_QUANTITY = BookField(INSTRUMENT, "ask", "quantity", 0)
ASK = BookField(INSTRUMENT, "ask", "price", 0)
TRADE_SIGNED_QTY = TradeAttrImpulse(INSTRUMENT, "signed_quantity")
TRADE_PRICE = TradeAttrImpulse(INSTRUMENT, "price")

MICROPRICE_TICKS = Expression(f"s0 * {TICKS}", [Microprice(INSTRUMENT)])
ONE = Constant(1.0)
LENGTH = Constant(5.0)
NUM_STD = Constant(2.0)

VALIDITY_CLOCK = Cond(
    Expression("s0 != 0", [TRADE_SIGNED_QTY]),
    ONE,
    Invalid(),
)

CLOCKED_EMA = EMA(MICROPRICE_TICKS, VALIDITY_CLOCK, LENGTH)
CLOCKED_WEMA = WeightedEMA(MICROPRICE_TICKS, ONE, VALIDITY_CLOCK, LENGTH)
CLOCKED_BB_MIDDLE = BollingerBand(MICROPRICE_TICKS, VALIDITY_CLOCK, LENGTH, NUM_STD, "middle")
CLOCKED_BB_UPPER = BollingerBand(MICROPRICE_TICKS, VALIDITY_CLOCK, LENGTH, NUM_STD, "upper")

IMPULSE_EMA = EMA(TRADE_SIGNED_QTY, ONE, LENGTH)
IMPULSE_WEMA = WeightedEMA(TRADE_SIGNED_QTY, ONE, ONE, LENGTH)
IMPULSE_VCEMA = VolumeClockedEMA(TRADE_SIGNED_QTY, ONE, LENGTH)
IMPULSE_BB_MIDDLE = BollingerBand(TRADE_SIGNED_QTY, ONE, LENGTH, NUM_STD, "middle")


def sampling_spec(output_path):
    fields = [
        BID,
        BID_QUANTITY,
        ASK_QUANTITY,
        ASK,
        TRADE_SIGNED_QTY,
        TRADE_PRICE,
        MICROPRICE_TICKS,
        VALIDITY_CLOCK,
        CLOCKED_EMA,
        CLOCKED_WEMA,
        CLOCKED_BB_MIDDLE,
        CLOCKED_BB_UPPER,
        IMPULSE_EMA,
        IMPULSE_WEMA,
        IMPULSE_VCEMA,
        IMPULSE_BB_MIDDLE,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[BookSampler(INSTRUMENT), TradeSampler(instrument=INSTRUMENT)],
        start_ts="2026-06-02T16:57:26 GMT",
        end_ts="2026-06-02T16:58:42 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class EmaClockAndImpulseSignalSamplingTests(unittest.TestCase):
    def test_ema_clock_and_impulse_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

            with expected.open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertGreaterEqual(len(rows), 200)


if __name__ == "__main__":
    unittest.main()
