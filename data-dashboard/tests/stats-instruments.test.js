const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({});
vm.runInContext(fs.readFileSync(require.resolve('../instrument-family.js'), 'utf8'), context);
vm.runInContext(fs.readFileSync(require.resolve('../stats-instruments.js'), 'utf8'), context);

test('families normalize quote currencies and wrapped assets', () => {
  for (const [instrument, family] of [['KURU1.CBBTCUSDC', 'BTC'], ['KURU1.WETHUSDC', 'ETH'], ['COINBASE.BTC-USD', 'BTC'], ['HYPERLIQUID.ETHUSDCP', 'ETH'], ['KURU1.XAUT0USDC', 'XAUT'], ['KURU1.MONUSDC', 'MON'], ['HYPERLIQUID.XYZ.ANTUSDCP', 'ANT'], ['HYPERLIQUID.XYZ.GOLDUSDCP', 'GOLD'], ['QFEX.NVDAUSDP', 'NVDA'], ['PYTH.EQUITY.US.NVDAUSD', 'NVDA'], ['COINBASE.ADAUSD', 'ADA'], ['KURU2.MONAUSD', 'MON'], ['PERPL.MONAUSDP', 'MON']]) {
    assert.equal(context.instrumentFamily(instrument, instrument.split('.')[0]), family);
  }
});

test('an old product link names no venue and keeps AUSD as the quote', () => {
  for (const product of ['MONAUSD', 'MONAUSDP', 'MONUSDC']) assert.equal(context.instrumentFamily(product), 'MON');
});

test('families drop USDG, KRW, and DRAKE AUSD quotes', () => {
  for (const [exchange, market, family] of [
    ['ARCUS', 'AAPLUSDGP', 'AAPL'], ['ARCUS', 'BTCUSDGP', 'BTC'], ['UPBIT', 'BTCKRW', 'BTC'],
    ['DRAKE', 'BTCAUSDP', 'BTC'], ['QFEX', 'NVDAUSDP', 'NVDA'],
  ]) assert.equal(context.instrumentFamily(market, exchange), family);
});

test('pool families drop the fee or tick spacing suffix', () => {
  for (const [instrument, family] of [['UNIV4.143.MONUSDC_500', 'MON'], ['UNIV3.143.WETHUSDC_500', 'ETH'], ['SLIPSTREAM.8453.ETHUSDC_100', 'ETH']]) {
    assert.equal(context.instrumentFamily(instrument, instrument.split('.')[0]), family);
  }
});

test('Stats search matches all words in any order and ignores case', () => {
  const ids = ['KURU1.MONUSDC', 'OKX.MONUSDT', 'OKX.BTCUSDT'];
  assert.deepEqual(context.statsMatches(ids, '  mon   Okx '), ['OKX.MONUSDT']);
  assert.deepEqual(context.statsMatches(ids, 'mon'), ids.slice(0, 2));
  assert.deepEqual(context.statsMatches(ids, ''), ids);
  assert.deepEqual(context.statsMatches(ids, 'unknown'), []);
});

test('pool families strip native, wrapped and stable quotes before resolving aliases', () => {
  for (const [instrument, family] of [
    ['SLIPSTREAM.99901.KNTQHYPE_200', 'KNTQ'],
    ['UNIV3.143.MEMEMON_3000', 'MEME'],
    ['UNIV4.143.CBBTCWETH_3000', 'BTC'],
    ['UNIV4.999.USDCUSDT0_100', 'USDC'],
    ['UNIV3.1.ABCETH_500', 'ABC'],
  ]) {
    assert.equal(context.instrumentFamily(instrument, instrument.split('.')[0]), family, instrument);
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
      assert.equal(context.instrumentFamily(venue + '.143.' + market, venue), family);
    }
  }
});

test("old links name renamed venues by their current names", () => {
  const { currentExchange } = require("../instrument-family");
  assert.deepEqual(["KURU", "DATABENTO", "OKX"].map(currentExchange), ["KURU1", "DB", "OKX"]);
});

test('selecting the displayed instrument supersedes a pending Stats request', () => {
  const input = new EventTarget();
  input.removeAttribute = input.setAttribute = () => {};
  input.blur = () => input.dispatchEvent(new Event('blur'));
  const list = new EventTarget();
  list.children = [];
  const choices = [];
  const page = vm.createContext({ document: new EventTarget() });
  vm.runInContext(fs.readFileSync(require.resolve('../stats-instruments.js'), 'utf8'), page);
  const search = page.createStatsInstrumentSearch(input, list, id => choices.push(id));
  const ids = ['OKX.BTCUSDT', 'OKX.ETHUSDT'];
  search.setData(ids, ids[0]);
  for (const id of [ids[1], ids[0]]) {
    list.closest = () => ({ textContent: id });
    list.dispatchEvent(new Event('click'));
  }
  assert.deepEqual(choices, [ids[1], ids[0]]);
});
