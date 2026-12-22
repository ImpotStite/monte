"""Sample BBO price- and quantity-change lookaheads on Coinbase level updates.

The Binance lookahead fixture in test_signal_sampling.py covers whole-book
snapshots. This case checks which level updates count as a BBO change.
"""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import unittest

from monte.signal_sampling import (
    BBOPriceChangeLookahead,
    BBOQuantityChangeLookahead,
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField, Midpoint, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).parent / 'fixtures'

# (fixture stem, instrument, init, start, end)
CASES = [
    (
        'coinbase_monusd_bbo_change_lookahead_2026-06-28_150000_150600',
        'COINBASE.MONUSD',
        '2026-06-28T14:45:00 GMT', '2026-06-28T15:00:00 GMT', '2026-06-28T15:06:00 GMT',
    ),
]


def sample_bbo_change_lookaheads(output_path: Path, instrument, init_ts, start_ts, end_ts) -> None:
    mid = Midpoint(instrument)
    signals = [
        BookField(instrument, 'bid', 'price', 0),
        BookField(instrument, 'bid', 'quantity', 0),
        BookField(instrument, 'ask', 'quantity', 0),
        BookField(instrument, 'ask', 'price', 0),
        TradeAttrImpulse(instrument, 'signed_quantity'),
        TradeAttrImpulse(instrument, 'price'),
        mid,
    ]
    spec = SignalSamplingSpec(
        signals=signals, output_signals=signals,
        lookaheads=[
            BBOPriceChangeLookahead(mid, instrument, length=1),
            BBOPriceChangeLookahead(mid, instrument, length=5),
            BBOQuantityChangeLookahead(mid, instrument, length=1),
            BBOQuantityChangeLookahead(mid, instrument, length=5),
        ],
        samplers=[
            BookSampler(instrument, bbo_quantity_only=True),
            TradeSampler(instrument),
        ],
        init_ts=init_ts, start_ts=start_ts, end_ts=end_ts,
        output_path=str(output_path), output_format='csv',
    )
    SignalSampling.run(spec, env={'MARKET_DATA_ROOT': FIXTURES / 'market_data'})


class BboChangeLookaheadSamplingTests(unittest.TestCase):
    def test_bbo_change_lookahead_sampling(self) -> None:
        for stem, instrument, init_ts, start_ts, end_ts in CASES:
            with self.subTest(instrument=instrument), TemporaryDirectory() as tmpdir:
                output = Path(tmpdir) / 'samples.csv'
                sample_bbo_change_lookaheads(output, instrument, init_ts, start_ts, end_ts)
                with output.open() as handle:
                    self.assertGreaterEqual(len(list(csv.DictReader(handle))), 200)
                expected = FIXTURES / f'{stem}.csv'
                assert_matches_fixture(self, output.read_text(), expected)


if __name__ == '__main__':
    unittest.main()
