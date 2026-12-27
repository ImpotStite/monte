"""Sample depth-limited book walks on BYBIT.MONUSDTP, where the feed runs out early.

The Bybit perp feed often ends inside 100 bps of the best price, so a 50k or
250k walk exhausts the displayed book without passing the depth limit. These
columns pair each max_depth_bps=100 walk with the unbounded walk so the effect
of the limit on a book with no far-away levels is visible.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import unittest

from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import PriceForNotional, PriceForSize
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields

FIXTURES = Path(__file__).parent / 'fixtures'
EXPECTED = FIXTURES / 'bybit_monusdtp_book_depth_limit_2026-06-28_145100_152100.csv'
INSTRUMENT = 'BYBIT.MONUSDTP'


def book_depth_limit_signals():
    walks = []
    for metric in ('bid', 'ask', 'mean'):
        for notional in (50_000, 250_000):
            for depth in (None, 100):
                walks.append(PriceForNotional(
                    INSTRUMENT, notional, metric,
                    invalid_if_out_of_size=False, max_depth_bps=depth,
                ))
    for depth in (None, 100):
        walks.append(PriceForSize(
            INSTRUMENT, 5_000_000, 'mean',
            invalid_if_out_of_size=False, max_depth_bps=depth,
        ))
    return [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        *walks,
    ]


def sample_book_depth_limit(output_path: Path, signals) -> None:
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[TradeSampler(INSTRUMENT)],
        init_ts='2026-06-28T14:46:00 GMT',
        start_ts='2026-06-28T14:51:00 GMT',
        end_ts='2026-06-28T15:21:00 GMT',
        output_path=str(output_path), output_format='csv',
        # The unbounded walks read every level.
        feed_settings={INSTRUMENT: {'max_book_depth_bps': 0}},
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class BybitBookDepthLimitSamplingTests(unittest.TestCase):
    def test_book_depth_limit_sampling(self) -> None:
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / 'samples.csv'
            sample_book_depth_limit(output, book_depth_limit_signals())
            with output.open() as handle:
                self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
            assert_matches_fixture(self, output.read_text(), EXPECTED)


if __name__ == '__main__':
    unittest.main()
