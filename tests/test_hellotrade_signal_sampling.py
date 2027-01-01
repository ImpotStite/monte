"""Recorded public-feed contract; no network required."""
import json
import os
from pathlib import Path
import subprocess
import unittest
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
FIXTURE = Path(__file__).parent / 'fixtures' / 'hellotrade' / 'messages.jsonl'
# Every market recorded before the recorder resolved its own: its native ID
# and the instrument ID its segments carry.
MARKETS = [(raw, f'HELLOTRADE.{raw}USDCP') for raw in
           ['BTC', 'ETH', 'SOL', 'QQQ', 'SPY', 'NVDA', 'TSLA', 'EWY', 'AMZN', 'XAU', 'XAG']]


def recorded_instruments(root):
    """A recorded instruments file listing every market by native ID."""
    path = root / 'hellotrade-recorded-instruments.json'
    path.write_text(json.dumps({'instruments': [{'native_id': raw} for raw, _ in MARKETS]}))
    return str(path)


def _configured_binary(env_var: str, default_rel: str) -> Path:
    configured = os.environ.get(env_var)
    if configured:
        path = Path(configured)
        if not path.is_file():
            raise FileNotFoundError(f"{env_var} points to missing binary: {path}")
        return path
    return REPO / default_rel


def recorder_binary() -> Path:
    return _configured_binary('MONTE_RECORDER_BINARY', 'target/debug/recorder')


def signal_sampling_binary() -> Path:
    return _configured_binary('MONTE_SIGNAL_SAMPLING_BINARY', 'target/debug/signal_sampling')


def build_binaries():
    if os.environ.get('MONTE_RECORDER_BINARY') and os.environ.get('MONTE_SIGNAL_SAMPLING_BINARY'):
        recorder_binary()
        signal_sampling_binary()
        return
    subprocess.run(['cargo', 'build', '-q', '-p', 'monte-market-data-recorder',
                    '--bin', 'recorder', '-p', 'monte-signal-sampling',
                    '--bin', 'signal_sampling'],
                   cwd=REPO, check=True)


class HelloTradeWireRecordingTests(unittest.TestCase):
    def test_recorded_book_and_trade_contract(self):
        rows = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
        self.assertGreaterEqual(len(rows), 200)
        times = [int(row['received_ns']) for row in rows]
        self.assertEqual(times, sorted(times))
        books = []
        trades = []
        for row in rows:
            message = row['message']
            if message['type'] != 'marketData':
                continue
            data = message['data']
            if message['channel'] == 'orderbook':
                books.append(data)
                self.assertIn('timeStamp', data)
                for side in ('bids', 'asks'):
                    for level in data[side]:
                        self.assertGreater(float(level['price']), 0)
                        self.assertGreaterEqual(float(level['quantity']), 0)
            elif message['channel'] == 'trades':
                trades.append(data)
                self.assertIn('timestamp', data)
                self.assertIn('price', data)
                self.assertIn('quantity', data)
        self.assertGreaterEqual(len(books), 200)
        self.assertTrue(any(float(t['quantity']) > 0 for t in trades))
        self.assertTrue(any(float(t['quantity']) == 0 for t in trades))
        self.assertIn('BTC', {b['symbol'] for b in books})
        self.assertIn('NVDA', {b['symbol'] for b in books})


def sample_recorded_data(data_root, output_dir, diagnostics=None):
    import csv
    from monte.signal_sampling import BookSampler, TradeSampler, SignalSampling, SignalSamplingSpec
    from monte.signals import BookField, TradeAttrImpulse
    rows = []
    columns = ['timestamp', 'BP', 'BQ', 'AQ', 'AP', 'trade_signed_quantity', 'trade_price', 'book', 'trade']
    for raw, instrument in MARKETS:
        files = list((data_root/'hellotrade/events'/raw).rglob('*_*.avro'))
        start = min(int(p.stem.split('_')[0]) for p in files)
        end = max(int(p.stem.split('_')[1]) for p in files)
        signals = [BookField(instrument, side, field, 0) for side,field in
                   [('bid','price'),('bid','quantity'),('ask','quantity'),('ask','price')]]
        signals += [TradeAttrImpulse(instrument,'signed_quantity'),TradeAttrImpulse(instrument,'price')]
        book, trade = BookSampler(instrument, intra_packet=True), TradeSampler(instrument, intra_packet=True)
        output = output_dir / f'{raw}.csv'
        spec = SignalSamplingSpec(signals=signals,output_signals=signals,samplers=[book,trade],
                               start_ts=start,end_ts=end,output_path=str(output),output_format='csv')
        result = SignalSampling.run(spec,binary_path=signal_sampling_binary(),
                              env={'MARKET_DATA_ROOT':str(data_root)})
        if diagnostics is not None:
            diagnostics.append(result.stderr)
        for row in csv.DictReader(output.read_text().splitlines()):
            keys=['timestamp','best_bid_price_0','best_bid_quantity_0','best_ask_quantity_0','best_ask_price_0',
                  'trade_signed_quantity','trade_price',book.id,trade.id]
            rows.append({'instrument':instrument,**dict(zip(columns,[row[k] for k in keys]))})
    rows.sort(key=lambda r:(int(r['timestamp']),r['instrument']))
    return rows


class HelloTradeSamplingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_binaries()

    def test_wire_to_avro_to_signal_sampling(self):
        import csv
        import io
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/'.env').write_text('')
            env={k:os.environ[k] for k in ('PATH','HOME') if k in os.environ}
            env.update(HELLOTRADE_INPUT_JSONL=str(FIXTURE.resolve()),MARKET_DATA_ROOT=str(root/'data'),
                       AVRO_CODEC='null',SEGMENT_SECONDS='900',MARKET_DATA_SEGMENT_SPOOL='none',
                       MARKET_DATA_RECORDED_INSTRUMENTS=recorded_instruments(root))
            subprocess.run([str(recorder_binary()), 'hellotrade'],cwd=root,env=env,check=True,capture_output=True,text=True)
            rows=sample_recorded_data(root/'data',root)
        self.assertGreaterEqual(len(rows),200)
        self.assertTrue(any(float(r['trade_signed_quantity'])>0 for r in rows))
        self.assertTrue(any(float(r['trade_signed_quantity'])<0 for r in rows))
        output=io.StringIO();writer=csv.DictWriter(output,fieldnames=list(rows[0]),lineterminator="\n");writer.writeheader();writer.writerows(rows)
        expected=FIXTURE.parent/'signals.csv'
        assert_matches_fixture(self, output.getvalue(), expected)

    def test_archived_cancellations_preserve_observed_recording(self):
        import copy
        from tempfile import TemporaryDirectory

        # Add synthetic cancellations after positive prints in the recorded
        # recording, including initial history and live trades across symbols.
        messages = []
        corrections = 0
        for line in FIXTURE.read_text().splitlines():
            row = json.loads(line)
            messages.append(row)
            message = row['message']
            if (message.get('channel') == 'trades'
                    and float(message.get('data', {}).get('quantity', '0')) > 0):
                correction = copy.deepcopy(row)
                correction['received_ns'] = str(int(row['received_ns']) + 1)
                correction['message']['data']['quantity'] = '-' + message['data']['quantity']
                messages.append(correction)
                corrections += 1
        self.assertGreater(corrections, 1)
        times = [int(row['received_ns']) for row in messages]
        self.assertEqual(times, sorted(times))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            wire = root / 'with-cancellations.jsonl'
            wire.write_text(''.join(json.dumps(row) + '\n' for row in messages))
            (root / '.env').write_text('')
            env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
            env.update(
                HELLOTRADE_INPUT_JSONL=str(wire),
                MARKET_DATA_ROOT=str(root / 'data'),
                AVRO_CODEC='null', SEGMENT_SECONDS='900',
                MARKET_DATA_SEGMENT_SPOOL='none',
                MARKET_DATA_RECORDED_INSTRUMENTS=recorded_instruments(root),
            )
            writer = subprocess.run(
                [str(recorder_binary()), 'hellotrade'],
                cwd=root, env=env, check=True, capture_output=True, text=True,
            )
            self.assertIn('trade cancellation', writer.stderr)
            diagnostics = []
            rows = sample_recorded_data(root / 'data', root, diagnostics)
            self.assertTrue(any('trade cancellation(s)' in log for log in diagnostics))
            self.assertTrue(any('original trades remain in replay' in log for log in diagnostics))
        import csv
        self.assertGreaterEqual(len(rows), 200)
        # Compare to the fixture without rewriting it: the cancellations must
        # leave the sampling exactly as the plain recording samples it, which
        # test_wire_to_avro_to_signal_sampling pins.
        expected = list(csv.DictReader((FIXTURE.parent / 'signals.csv').read_text().splitlines()))
        self.assertTrue(rows == expected, 'sampling differs from tests/fixtures/hellotrade/signals.csv')

    def test_a_recording_catalogs_from_its_segment_headers(self):
        # The recorder writes each market's definition into its segments, so
        # the catalog names them with no sidecar.
        from tempfile import TemporaryDirectory
        from monte.market_data.catalog import classify_partition
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / '.env').write_text('')
            env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
            env.update(HELLOTRADE_INPUT_JSONL=str(FIXTURE.resolve()), MARKET_DATA_ROOT=str(root / 'data'),
                       AVRO_CODEC='null', SEGMENT_SECONDS='900', MARKET_DATA_SEGMENT_SPOOL='none',
                       MARKET_DATA_RECORDED_INSTRUMENTS=recorded_instruments(root))
            subprocess.run([str(recorder_binary()), 'hellotrade'], cwd=root, env=env,
                           check=True, capture_output=True, text=True)
            for raw, instrument in MARKETS:
                segment = sorted((root / 'data/hellotrade/events' / raw).rglob('*.avro'))[0]
                key, stream = classify_partition(('hellotrade', 'events', raw), segment_path=segment)
                self.assertEqual(key.instrument_id, instrument)
                self.assertEqual(stream, 'events')


if __name__ == '__main__':
    unittest.main()
