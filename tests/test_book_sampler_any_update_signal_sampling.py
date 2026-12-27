"""Sample BookSampler's any-book-update mode where a trade changes the book.

On Binance a trade cleans the level it prints at, and that change reaches the
feed as a synthetic book cycle after the trade. This fixture samples every book
update, at the end of the packet and within it, so whether such a cycle counts
shows here. The order-keyed case, a trade that proves resting orders stale, is
covered by a unit test in crates/signal_sampling: no fixture window holds one
in a packet without a book update of its own.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import unittest

from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import book_level_fields, trade_fields

FIXTURES = Path(__file__).parent / 'fixtures'

# (fixture stem, instrument, init, start, end)
CASES = [
    (
        'binance_perp_monusdt_any_book_update_2026-06-28_150000_150200',
        'BINANCE.MONUSDTP',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:02:00 GMT',
    ),
]


def sample_any_book_update(output_path: Path, instrument, init_ts, start_ts, end_ts) -> None:
    signals = [
        *book_level_fields(instrument),
        *trade_fields(instrument),
    ]
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        samplers=[
            BookSampler(instrument),
            BookSampler(instrument, intra_packet=True),
            TradeSampler(instrument, intra_packet=True),
        ],
        init_ts=init_ts, start_ts=start_ts, end_ts=end_ts,
        feed_settings=trades_lead(instrument),
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class BookSamplerAnyUpdateSamplingTests(unittest.TestCase):
    def test_any_book_update_sampling(self) -> None:
        for stem, instrument, init_ts, start_ts, end_ts in CASES:
            with self.subTest(instrument=instrument), TemporaryDirectory() as tmpdir:
                output = Path(tmpdir) / 'samples.csv'
                sample_any_book_update(output, instrument, init_ts, start_ts, end_ts)
                with output.open() as handle:
                    self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
                expected = FIXTURES / f'{stem}.csv'
                assert_matches_fixture(self, output.read_text(), expected)


if __name__ == '__main__':
    unittest.main()
