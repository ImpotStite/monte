const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({});
vm.runInContext(fs.readFileSync(require.resolve('../instrument-family.js'), 'utf8'), context);
vm.runInContext(fs.readFileSync(require.resolve('../stats-instruments.js'), 'utf8'), context);
const parts = context.statsInstrumentParts;
const options = (items, filters, key) => JSON.parse(JSON.stringify(context.statsInstrumentOptions(items.map(parts), filters, key)));

test('families normalize quote currencies and wrapped assets', () => {
  for (const [instrument, family] of [['KURU1.CBBTCUSDC', 'BTC'], ['KURU1.WETHUSDC', 'ETH'], ['COINBASE.BTC-USD', 'BTC'], ['HYPERLIQUID.ETHUSDCP', 'ETH'], ['KURU1.XAUT0USDC', 'XAUT'], ['KURU1.MONUSDC', 'MON'], ['HYPERLIQUID.XYZ.ANTUSDCP', 'ANT'], ['HYPERLIQUID.XYZ.GOLDUSDCP', 'GOLD'], ['QFEX.NVDAUSDP', 'NVDA'], ['PYTH.EQUITY.US.NVDAUSD', 'NVDA'], ['COINBASE.ADAUSD', 'ADA'], ['KURU2.MONAUSD', 'MON'], ['PERPL.MONAUSDP', 'MON']]) {
    assert.equal(parts(instrument).family, family);
    assert.equal(parts(instrument).exchange, instrument.split('.')[0]);
  }
});

test('an old product link names no venue and keeps AUSD as the quote', () => {
  for (const product of ['MONAUSD', 'MONAUSDP', 'MONUSDC']) assert.equal(context.instrumentFamily(product), 'MON');
});

test('pool families drop the fee or tick spacing suffix', () => {
  for (const [instrument, family] of [['UNIV4.143.MONUSDC_500', 'MON'], ['UNIV3.143.WETHUSDC_500', 'ETH'], ['SLIPSTREAM.8453.ETHUSDC_100', 'ETH']]) {
    assert.equal(parts(instrument).family, family);
  }
});

test('counts reflect other filters; exchanges sort alphabetically with empty or active filters', () => {
  const items = ['KURU1.CBBTCUSDC', 'KURU1.WETHUSDC', 'COINBASE.BTC-USD'];
  const filters = { exchange: new Set(), family: new Set() };
  assert.deepEqual(options(items, filters, 'exchange'), [['COINBASE', 1], ['KURU1', 2]]);
  filters.family.add('ETH');
  assert.deepEqual(options(items, filters, 'exchange'), [['COINBASE', 0], ['KURU1', 1]]);
  filters.exchange.add('COINBASE');
  assert.deepEqual(options(items, filters, 'family'), [['BTC', 1], ['ETH', 0]]);
});

test('large menus use numeric-aware labels and retain unknown URL selections', () => {
  const items = Array.from({ length: 21 }, (_, i) => `EX.ASSET${20 - i}USD`);
  const filters = { exchange: new Set(), family: new Set(['UNKNOWN']) };
  const result = options(items, filters, 'family');
  assert.deepEqual(result.slice(0, 3).map(([name]) => name), ['ASSET0', 'ASSET1', 'ASSET2']);
  assert.deepEqual(result.at(-1), ['UNKNOWN', 0]);
});

test('pool families strip native, wrapped and stable quotes before resolving aliases', () => {
  for (const [instrument, family] of [
    ['SLIPSTREAM.99901.KNTQHYPE_200', 'KNTQ'],
    ['UNIV3.143.MEMEMON_3000', 'MEME'],
    ['UNIV4.143.CBBTCWETH_3000', 'BTC'],
    ['UNIV4.999.USDCUSDT0_100', 'USDC'],
    ['UNIV3.1.ABCETH_500', 'ABC'],
  ]) {
    assert.equal(parts(instrument).family, family, instrument);
  }
});

test('Pendle families group expiries and addresses by token kind and asset', () => {
  for (const venue of ['PENDLE', 'PENDLELOB']) {
    for (const [market, family] of [
      ['PT_SUSDE_28JAN2027_9BF15C', 'PT-SUSDE'],
      ['YT_SUSDE_28JAN2027_9BF15C', 'YT-SUSDE'],
      ['PT_SUSDE_25MAR2027_123456', 'PT-SUSDE'],
      ['PT_USDE_28JAN2027_654321', 'PT-USDE'],
    ]) {
      assert.equal(parts(venue + '.143.' + market).family, family);
    }
  }
});
