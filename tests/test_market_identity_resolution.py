import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.market_data.catalog import UnresolvedMarketError, classify_partition
from monte.market_data.legacy_market import render_sidecar, sidecar_payload


def write_sidecar(market_dir: Path, instrument: str) -> None:
    market_dir.mkdir(parents=True, exist_ok=True)
    (market_dir / 'legacy-market.json').write_text(render_sidecar(sidecar_payload(
        venue=market_dir.parts[-3] if len(market_dir.parts) >= 3 else '',
        instrument=instrument, market={}, venue_config={})))


# One market directory per venue layout, and the instrument its sidecar names.
CASES = [
    ('kuru/incremental/0xabc', 'KURU.MONUSDC'),
    ('kuru2/snapshot/0xabc', 'KURU2.MONUSDC'),
    ('crystal/incremental/0xabc', 'CRYSTAL.MONUSDC'),
    ('hyperliquid/events/@107', 'HYPERLIQUID.HYPEUSDC'),
    ('coinbase/events/MON-USD', 'COINBASE.MONUSD'),
    ('kraken/events/BTC-USD', 'KRAKEN.BTCUSD'),
    ('db/equsm/events/SPY', 'DB.EQUSM.SPY'),
    ('hellotrade/events/BTC', 'HELLOTRADE.BTCUSDCP'),
    ('okx/swap/events/MON-USDT-SWAP', 'OKX.MONUSDTP'),
    ('lighter/perp/events/MON', 'LIGHTER.MONUSDCP'),
    ('arcus/perp/events/BTC-USD', 'ARCUS.BTCUSDGP'),
    ('edgex/perp/events/30000001', 'EDGEX.BTCUSDCP'),
    ('extended/perp/events/BTCUSDCP', 'EXTENDED.BTCUSDCP'),
    ('extended/spot/events/BTCUSDC', 'EXTENDED.BTCUSDC'),
    ('qfex/events/AAPLUSDP', 'QFEX.AAPLUSDP'),
    ('kalshi/event/events/KXBTC-26DEC31-T100000', 'KALSHI.KXBTC-26DEC31-T100000'),
    ('kalshi/perp/events/XRPUSDP', 'KALSHI.PERP.XRPUSDP'),
    ('binance/usdm/events/MONUSDT', 'BINANCE.MONUSDTP'),
    ('bybit/spot/events/MONUSDT', 'BYBIT.MONUSDT'),
]


class MarketIdentityResolutionTests(unittest.TestCase):
    def test_every_venue_names_a_market_from_its_sidecar_and_nothing_else(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for relative, instrument in CASES:
                with self.subTest(market_dir=relative):
                    prefix = tuple(relative.split('/'))
                    segment = root / relative / '2026/09/20/100_200.avro'
                    segment.parent.mkdir(parents=True)
                    segment.write_bytes(b'closed')
                    # The path alone names nothing, not even a symbol in it.
                    with self.assertRaisesRegex(UnresolvedMarketError, 'legacy-market.json'):
                        classify_partition(prefix, segment_path=segment)
                    write_sidecar(root / relative, instrument)
                    key, stream = classify_partition(prefix, segment_path=segment)
                    self.assertEqual(key.instrument_id, instrument)
                    self.assertEqual(stream, prefix[-2] if len(prefix) == 3 else 'events')

    def test_a_sidecar_naming_another_venue_is_refused(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            segment = root / 'crystal/incremental/0xabc/2026/09/20/100_200.avro'
            segment.parent.mkdir(parents=True)
            segment.write_bytes(b'closed')
            write_sidecar(root / 'crystal/incremental/0xabc', 'KURU2.MONUSDC')
            with self.assertRaisesRegex(UnresolvedMarketError, 'not a CRYSTAL instrument'):
                classify_partition(('crystal', 'incremental', '0xabc'), segment_path=segment)

    def test_unresolved_entries_stay_queued_and_recover_once_sidecars_exist(self):
        import csv
        import json
        from monte.market_data.metadata_db import write_spool_segments_csv

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            spool = root / 'spool'
            spool.mkdir()
            for index, (relative, _) in enumerate(CASES):
                path = root / relative / '2026/09/20/100_200.avro'
                path.parent.mkdir(parents=True)
                path.write_bytes(b'closed')
                (spool / f'{index}.json').write_text(json.dumps({'local_path': str(path)}))
            options = dict(market_data_root=root, spool_root=spool, output_path=root / 'out.csv', colo='fal')
            with self.assertLogs('monte.market_data.metadata_db', level='ERROR') as logs:
                batch = write_spool_segments_csv(**options)
            self.assertEqual(batch.row_count, 0)
            self.assertEqual(len(logs.output), len(CASES))
            self.assertTrue(all((spool / f'{i}.json').exists() for i in range(len(CASES))))
            for relative, instrument in CASES:
                write_sidecar(root / relative, instrument)
            batch = write_spool_segments_csv(**options)
            self.assertEqual(batch.row_count, len(CASES))
            with (root / 'out.csv').open() as handle:
                ids = {row['instrument_id'] for row in csv.DictReader(handle)}
            self.assertEqual(ids, {instrument for _, instrument in CASES})
