import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const source = readFileSync(new URL('../src/ui/viewer.js', import.meta.url), 'utf8');
function page() {
  const context = vm.createContext({strategies: new Map(), books: new Map(), escapeHtml: String,
    now: 10_000, currentViewerUnixMs() { return context.now; }, maxLevels: 15, serverBookDepth: 50});
  for (const [start, end] of [
    ['function canonicalInstrument(', 'function applySnapshot('],
    ['function renderOrderTotals(', 'const ORDER_STATE_ORDER'],
    ['const ORDER_STATE_ORDER', 'function formatPrice('],
    ['function formatPrice(', 'function initialMaxLevels('],
  ]) vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  return context;
}
const book = trades => ({
  asks: [{price: 11, quantity: 100}, {price: 12, quantity: 50}],
  bids: [{price: 10, quantity: 100}, {price: 9, quantity: 50}],
  trades,
});
const trade = overrides => ({side: 'sell', price: 10, quantity: 250, count: 2, last_trade_unix_ms: 10_000, ...overrides});
const rows = html => html.match(/<tr class="(?:ask|bid|emptied)-row"[^>]*>[\s\S]*?<\/tr>/g);
const rowAt = (html, price) => rows(html).find(row => row.includes(`number-int">${price}<`));

test('a trade shows at its price, colored by its aggressor, fading from its last trade', () => {
  const context = page();
  const html = context.renderBookRows(book([trade(), trade({side: 'buy', price: 12, quantity: 0.5, count: 1})]), new Map());
  assert.match(html, /<th class="trades"[^>]*>Trades<\/th>/);
  const [ask12, ask11, bid10, bid9] = rows(html);
  assert.match(ask12, /trade-qty trade-buy" style="animation-delay:-0ms" title="1 buy">0\.5</);
  assert.match(bid10, /trade-qty trade-sell[^>]*title="2 sells">.*250/);
  assert.doesNotMatch(ask11 + bid9, /trade-qty/);
  context.now = 11_500;
  assert.match(context.renderBookRows(book([trade()]), new Map()), /animation-delay:-1500ms/);
  context.now = 13_000;
  assert.doesNotMatch(context.renderBookRows(book([trade()]), new Map()), /trade-qty/);
});

test('a buy at an offer that is now a bid shows on the bid, and one price shows one side', () => {
  const context = page();
  const buy = trade({side: 'buy', count: 1, quantity: 3});
  let html = context.renderBookRows(book([buy]), new Map());
  assert.equal(rows(html).length, 4);
  assert.match(rowAt(html, 10), /^<tr class="bid-row"[^>]*>.*trade-buy[^>]*title="1 buy">3</s);
  // The server keeps one side per price; given two, the latest shows alone.
  html = context.renderBookRows(book([buy, trade({last_trade_unix_ms: 9_000})]), new Map());
  assert.match(rowAt(html, 10), /trade-buy[^>]*>3</);
  assert.doesNotMatch(html, /trade-sell/);
  html = context.renderBookRows(book([trade({last_trade_unix_ms: 9_000}), buy]), new Map());
  assert.doesNotMatch(html, /trade-sell/);
  html = context.renderBookRows(book([trade({side: 'buy', last_trade_unix_ms: 9_000}), trade()]), new Map());
  assert.match(rowAt(html, 10), /trade-sell[^>]*>250</);
  assert.doesNotMatch(html, /trade-buy/);
});

test('a trade at a level the book no longer has keeps a row on neither side', () => {
  const context = page();
  const at = (price, side = 'sell') => context.renderBookRows(book([trade({price, side})]), new Map());
  // Between two shown asks, or two shown bids.
  let html = at(11.5, 'buy');
  assert.match(html, /number-int">12<[\s\S]*emptied-row[\s\S]*number-frac">5<[\s\S]*trade-buy[^>]*>250<[\s\S]*number-int">11<[\s\S]*mid-row/);
  assert.deepEqual(rows(html).map(row => row.match(/class="(\w+)-row"/)[1]), ['ask', 'emptied', 'ask', 'bid', 'bid']);
  html = at(9.5);
  assert.match(html, /mid-row[\s\S]*number-int">10<[\s\S]*emptied-row[\s\S]*number-frac">5<[\s\S]*number-int">9</);
  assert.match(html, /emptied-row[\s\S]*?width:0%/);
  context.now = 13_000;
  assert.doesNotMatch(at(9.5), /emptied-row/);
});

test('trades inside the spread share one row with no price, from the server total', () => {
  const context = page();
  const spread = overrides => ({side: 'buy', quantity: 7, count: 3, last_trade_unix_ms: 9_500, ...overrides});
  // A level inside the spread gets no row of its own.
  const levelsOnly = book([trade({price: 10.25}), trade({price: 10.75, side: 'buy'})]);
  let html = context.renderBookRows(levelsOnly, new Map());
  assert.equal(rows(html).length, 4);
  // The spread row shows even empty, spanning all columns so the mid price is not truncated.
  assert.match(html, /<tr class="spread-row mid-row"[^>]*>\s*<td colspan="4" class="mid-label"[^>]*>[\s\S]*?<\/td>\s*<\/tr>/);
  assert.doesNotMatch(html, /trade-qty/);
  assert.match(context.renderBookRows({asks: [], bids: []}, new Map()), /spread-row[\s\S]*mid-row/);
  html = context.renderBookRows({...levelsOnly, spread_trades: spread()}, new Map());
  const row = html.match(/<tr class="spread-row mid-row"[\s\S]*?<\/tr>/)[0];
  assert.match(row, /<td colspan="2" class="mid-label"[^>]*>/);
  assert.match(row, /trade-qty trade-buy" style="animation-delay:-500ms" title="3 buys">7</);
  assert.doesNotMatch(row, /trade-sell/);
  // Between the asks and the mid row.
  assert.match(html, /number-int">11<[\s\S]*spread-row[\s\S]*mid-row[\s\S]*number-int">10</);
  assert.match(context.renderBookRows({...book([]), spread_trades: spread({side: 'sell', count: 1})}, new Map()), /trade-sell[^>]*title="1 sell"/);
  for (const bad of [{last_trade_unix_ms: 7_000}, {quantity: 0}, {side: 'bid'}]) {
    assert.doesNotMatch(context.renderBookRows({...book([]), spread_trades: spread(bad)}, new Map()), /trade-qty/, JSON.stringify(bad));
  }
  context.books.set('TEST.USD', {...book([]), spread_trades: spread()});
  assert.equal(context.hasFadingTrades(), true);
  context.now = 12_500;
  assert.equal(context.hasFadingTrades(), false);
});

test('our full fill inside the spread shows on the spread row', () => {
  const context = page();
  const orders = new Map([['buy|10.5', {...context.emptyOrderLevel(), side: 'buy', price: 10.5, fills: [{quantity: 4, age: 100}]}]]);
  const html = context.renderBookRows(book([]), orders);
  assert.equal(rows(html).length, 4);
  assert.match(html, /spread-row[\s\S]*<td colspan="3" class="mid-label"[^>]*>[\s\S]*<td class="orders">.*order-full-fill.*4[\s\S]*<td class="depth"><\/td>/);
});

test('an empty row counts toward the levels shown, pushing out the worst level', () => {
  const context = page();
  context.maxLevels = 2;
  const html = context.renderBookRows(book([trade({price: 9.5}), trade({side: 'buy', price: 11.5})]), new Map());
  assert.equal(rows(html).length, 4);
  // The ask at 12 and the bid at 9 make way for the empty rows.
  assert.deepEqual(rows(html).map(row => row.match(/class="(\w+)-row"/)[1]), ['emptied', 'ask', 'bid', 'emptied']);
  assert.doesNotMatch(html, /number-int">12</);
});

test('a trade past the worst bid or ask shown does not display', () => {
  const context = page();
  for (const price of [8, 13]) {
    const html = context.renderBookRows(book([trade({price})]), new Map());
    assert.equal(rows(html).length, 4, String(price));
    assert.doesNotMatch(html, /trade-qty|emptied-row/, String(price));
  }
  context.maxLevels = 1;
  assert.doesNotMatch(context.renderBookRows(book([trade({price: 9})]), new Map()), /trade-qty|number-int">9</);
  // With one side empty, a trade past the side that is shown does not display either.
  const asksOnly = {asks: [{price: 11, quantity: 100}], bids: [], trades: [trade()]};
  context.maxLevels = 15;
  assert.doesNotMatch(context.renderBookRows(asksOnly, new Map()), /trade-qty/);
});

test('missing, stale, or invalid trades are ignored', () => {
  const context = page();
  assert.equal(context.tradeLevelsForBook({}).size, 0);
  for (const bad of [{quantity: 0}, {quantity: NaN}, {quantity: -1}, {last_trade_unix_ms: 'x'}, {last_trade_unix_ms: 1}, {side: 'bid'}, {price: 'x'}]) {
    assert.equal(context.tradeLevelsForBook(book([trade(bad)])).size, 0, JSON.stringify(bad));
  }
  context.books.set('TEST.USD', book([trade()]));
  assert.equal(context.hasFadingTrades(), true);
  context.now = 13_000;
  assert.equal(context.hasFadingTrades(), false);
});


test('eight levels use at most seventeen body rows, including spread trades and the midpoint', () => {
  const context = page();
  context.maxLevels = 8;
  const b = {asks: Array.from({length: 12}, (_, i) => ({price: 101 + i, quantity: 1})),
    bids: Array.from({length: 12}, (_, i) => ({price: 100 - i, quantity: 1})),
    trades: [trade({price: 103.5}), trade({price: 96.5})],
    spread_trades: {side: 'buy', quantity: 2, count: 1, last_trade_unix_ms: 10000}};
  const html = context.renderBookRows(b, new Map());
  const body = html.match(/<tbody>([\s\S]*?)<\/tbody>/)[1];
  assert.equal((body.match(/<tr /g) || []).length, 17);
  assert.match(body, /spread-row mid-row/);
  assert.match(body, /trade-buy/);
});

test('thin and empty books keep the midpoint centered', () => {
  const context = page();
  context.maxLevels = 8;
  for (const levels of [{...book([]), asks: []}, {asks: [], bids: []}]) {
    const html = context.renderBookRows(levels, new Map());
    const body = html.match(/<tbody>([\s\S]*?)<\/tbody>/)[1];
    const tags = body.match(/<tr [^>]*>/g);
    assert.equal(tags.length, 17);
    assert.equal(tags.findIndex(tag => tag.includes('mid-row')), 8);
  }
});
