"""Sample clocked signals whose clock turns on during the end-of-packet step.

Uses synthetic Hyperliquid MON perpetual data (`BookSampler` + `TradeSampler`).
Two `Aggregate` signals update at the end of every packet, one after the other:

1. `AVERAGE`, the running mean of `Microprice` (in ticks), is what the clocked
   signals sample.
2. `PACKETS` counts the packets, and depends on `AVERAGE` so that it always
   updates second. `CLOCK` is `1` on every third packet and `0` on the rest.

On a third packet `AVERAGE` therefore moves while `CLOCK` is still `0`, and
`CLOCK` turns on later in the same propagation. The clocked signals must sample
the new average then, exactly once, and hold on the other packets.
"""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import (
    Aggregate, BollingerBand, Constant, EMA, EWCovariance, Expression, Microprice,
    RollingRank, TreeEnsemble, WeightedEMA,
)
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "hyperliquid_perp_monusdcp_end_of_packet_clock_2026-06-02_165726_165842"
INSTRUMENT = "HYPERLIQUID.MONUSDCP"

MICROPRICE_TICKS = Expression("s0 * 1000000", [Microprice(INSTRUMENT)])
AVERAGE = Aggregate(MICROPRICE_TICKS, "mean")
PACKETS = Aggregate(AVERAGE, "count")
CLOCK = Expression("mod(s0, 3) == 0", [PACKETS])
LENGTH = Constant(5.0)

CLOCKED_EMA = EMA(AVERAGE, CLOCK, LENGTH)
HELD = (
    CLOCKED_EMA,
    WeightedEMA(AVERAGE, PACKETS, CLOCK, LENGTH),
    BollingerBand(AVERAGE, CLOCK, LENGTH, Constant(2.0), "upper"),
    RollingRank(AVERAGE, CLOCK, 4, "median", min_periods=2),
    RollingRank(AVERAGE, CLOCK, 4, "iqr"),
    EWCovariance(
        PACKETS, AVERAGE, CLOCK, output="cov", half_life_s=10.0, min_samples=2,
    ),
    EWCovariance(
        PACKETS, AVERAGE, CLOCK, output="beta", half_life_s=10.0, min_samples=4,
    ),
    TreeEnsemble(
        [PACKETS],
        [{
            "split_indices": [0, 0, 0],
            "split_conditions": [100.0, 1.0, 2.0],
            "left_children": [1, -1, -1],
            "right_children": [2, -1, -1],
            "default_left": [True, True, True],
        }],
        clock=CLOCK,
    ),
)


def sampling_spec(output_path):
    fields = [MICROPRICE_TICKS, AVERAGE, PACKETS, CLOCK, *HELD]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[BookSampler(INSTRUMENT), TradeSampler(instrument=INSTRUMENT)],
        start_ts="2026-06-02T16:57:26 GMT",
        end_ts="2026-06-02T16:58:42 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class EndOfPacketClockSignalSamplingTests(unittest.TestCase):
    def test_clock_that_turns_on_after_its_input_moves(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            produced = output.read_text()
        assert_matches_fixture(self, produced, FIXTURES / f"{STEM}.csv", min_rows=200)
        rows = list(csv.DictReader(produced.splitlines()))
        average, packets, ema = (
            [float(row[str(signal.id)] or "nan") for row in rows]
            for signal in (AVERAGE, PACKETS, CLOCKED_EMA)
        )
        held = [[row[str(signal.id)] for signal in HELD] for row in rows]
        # One row per packet, so each row shows what its own packet did.
        self.assertEqual(packets, list(range(1, len(rows) + 1)))
        ticks = 0
        for i in range(3, len(rows)):
            if packets[i] % 3:
                self.assertEqual(held[i], held[i - 1], f"packet {packets[i]}")
            else:
                # A length of 5 gives alpha = 1/3.
                expected = ema[i - 1] + (average[i] - ema[i - 1]) / 3
                self.assertAlmostEqual(ema[i], expected, places=6)
                ticks += 1
        self.assertGreater(ticks, 70)


if __name__ == "__main__":
    unittest.main()
