import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const source = readFileSync(new URL('../src/ui/ladder_motion.js', import.meta.url), 'utf8');
const trade = (price, side = 'buy', extra = {}) => ({price, side, quantity: 10, count: 1,
  last_trade_unix_ms: 10000, ...extra});
function fixture(reduced = false) {
  const window = {matchMedia: () => ({matches: reduced})};
  vm.runInNewContext(source, {window, document: {createElement: () => ({style: {}})}});
  const m = new window.LadderMotion();
  const arrows = [];
  const tops = new Map([[101, 148], [102, 124], [103, 100]]);
  const viewport = {scrollTop: 0, getBoundingClientRect: () => ({top: 50}), append: arrow => arrows.push(arrow)};
  const spread = {getBoundingClientRect: () => ({top: 180, height: 24})};
  const ladder = {dataset: {instrument: 'A'},
    querySelector: selector => selector === '.book-scroll' ? viewport : spread,
    querySelectorAll: () => [...tops].map(([price, top]) => ({dataset: {price: String(price)},
      getBoundingClientRect: () => ({top, height: 24})}))};
  const root = {querySelectorAll: () => [ladder]};
  const book = {valid: true, bids: [{price: 100}], asks: [{price: 104}], trades: []};
  const render = (now = 0) => {
    arrows.length = 0;
    m.apply(root, new Map([['A', book]]), String, now, 10000 + now);
    return arrows;
  };
  return {m, arrows, tops, root, book, render};
}

test('buy arrows visit lower prices first even when the snapshot is unordered', () => {
  const f = fixture();
  f.book.trades = [trade(103), trade(101), trade(102)];
  assert.equal(f.render()[0].ariaLabel, 'Buy trade at 101');
  assert.equal(f.render(10)[0].ariaLabel, 'Buy trade at 101');
  assert.equal(f.render(30)[0].ariaLabel, 'Buy trade at 102');
  assert.equal(f.render(60)[0].ariaLabel, 'Buy trade at 103');
  assert.equal(f.m.tradeStates.get('A').buy.queue.length, 0);
});

test('sell arrows visit higher prices first', () => {
  const f = fixture();
  f.book.trades = [trade(101, 'sell'), trade(103, 'sell'), trade(102, 'sell')];
  assert.equal(f.render()[0].ariaLabel, 'Sell trade at 103');
  assert.equal(f.arrows[0].textContent, '↓');
  assert.equal(f.render(30)[0].ariaLabel, 'Sell trade at 102');
  assert.equal(f.render(60)[0].ariaLabel, 'Sell trade at 101');
});

test('an arrow follows its price downward during recentering without restarting its fade', () => {
  const f = fixture();
  f.book.trades = [trade(103)];
  assert.equal(f.render()[0].style.top, '50px');
  f.tops.set(103, 172);
  assert.equal(f.render(1100)[0].style.top, '122px');
  assert.equal(f.arrows[0].ariaLabel, 'Buy trade at 103');
  assert.equal(f.render(3000).length, 0);
  assert.equal(f.m.nextDelay(3000), null);
});

test('new trades at the same price refresh the arrow, but repeated snapshots do not replay', () => {
  const f = fixture();
  f.book.trades = [trade(101)];
  f.render();
  f.render(1000);
  assert.equal(f.m.tradeStates.get('A').buy.active.expires, 2000);
  f.book.trades = [trade(101, 'buy', {last_trade_unix_ms: 11000, count: 2, quantity: 20})];
  f.render(1000);
  assert.equal(f.m.tradeStates.get('A').buy.active.expires, 3000);
  f.render(1100);
  assert.equal(f.m.tradeStates.get('A').buy.queue.length, 0);
});

test('spread trades use the spread row; off-screen prices do not place a false arrow', () => {
  const f = fixture();
  f.book.trades = [trade(102.5)];
  assert.equal(f.render()[0].style.top, '130px');
  f.book.trades = [trade(110, 'sell', {last_trade_unix_ms: 10030})];
  assert.ok(f.render(30).every(arrow => !arrow.ariaLabel.includes('110')));
});

test('unseeded books show trades; expired trades, removed ladders, and reduced motion are handled', () => {
  const f = fixture();
  f.book.trades = [trade(101, 'buy', {last_trade_unix_ms: 7000}), trade(102, 'buy', {quantity: 0})];
  assert.equal(f.render().length, 0);
  f.book.trades = [trade(101)];
  f.render();
  f.book.valid = false;
  assert.equal(f.render(10).length, 1);
  assert.equal(f.arrows[0].ariaLabel, 'Buy trade at 101');
  assert.equal(f.m.tradeStates.size, 1);
  f.book.valid = true;
  f.render(20);
  f.m.apply({querySelectorAll: () => []}, new Map(), String, 30, 10030);
  assert.equal(f.m.tradeStates.size, 0);
  const reduced = fixture(true);
  reduced.book.trades = [trade(103), trade(101), trade(102)];
  assert.equal(reduced.render()[0].ariaLabel, 'Buy trade at 103');
  assert.equal(reduced.m.tradeStates.get('A').buy.queue.length, 0);
});


test('opposite trades immediately replace the arrow and cancel pending steps in both directions', () => {
  const f = fixture();
  f.book.trades = [trade(101), trade(102), trade(103)];
  assert.equal(f.render()[0].textContent, '↑');
  f.book.trades.push(trade(102, 'sell', {last_trade_unix_ms: 10010}));
  assert.equal(f.render(10).length, 1);
  assert.equal(f.arrows[0].textContent, '↓');
  assert.equal(f.m.tradeStates.get('A').buy.queue.length, 0);
  assert.equal(f.m.tradeStates.get('A').buy.active, null);
  assert.equal(f.render(15)[0].textContent, '↓');
  f.book.trades.push(trade(103, 'buy', {last_trade_unix_ms: 10020, count: 2}));
  assert.equal(f.render(20).length, 1);
  assert.equal(f.arrows[0].textContent, '↑');
  assert.equal(f.m.tradeStates.get('A').sell.active, null);
  assert.equal(f.render(60).length, 1);
  assert.equal(f.arrows[0].ariaLabel, 'Buy trade at 103');
});

test('mixed snapshots select the newest side and older opposite totals cannot restore an arrow', () => {
  const f = fixture();
  f.book.trades = [trade(101, 'buy', {last_trade_unix_ms: 9990}), trade(103, 'sell')];
  assert.equal(f.render().length, 1);
  assert.equal(f.arrows[0].textContent, '↓');
  f.book.trades.push(trade(102, 'buy', {last_trade_unix_ms: 9995}));
  assert.equal(f.render(10).length, 1);
  assert.equal(f.arrows[0].textContent, '↓');
  f.book.trades.push(trade(102, 'buy'));
  assert.equal(f.render(20).length, 1);
  assert.equal(f.arrows[0].textContent, '↑');
  assert.equal(f.render(30).length, 1);
  assert.equal(f.arrows[0].textContent, '↑');
});


test('trades show before the first valid book snapshot', () => {
  const f = fixture();
  f.book.valid = false;
  f.book.trades = [trade(101)];
  assert.equal(f.render().length, 1);
  assert.equal(f.arrows[0].ariaLabel, 'Buy trade at 101');
  f.book.trades.push(trade(102, 'sell', {last_trade_unix_ms: 10010}));
  assert.equal(f.render(10).length, 1);
  assert.equal(f.arrows[0].ariaLabel, 'Sell trade at 102');
  f.book.valid = true;
  assert.equal(f.render(20).length, 1);
});


test('same-side arrows retain the extreme until expiry or an opposite trade resets it', () => {
  for (const side of ['buy', 'sell']) {
    const f = fixture();
    const peak = side === 'buy' ? 103 : 101;
    const opposite = side === 'buy' ? 'sell' : 'buy';
    f.book.trades = [trade(peak, side)];
    f.render();
    f.book.trades.push(trade(102, side, {last_trade_unix_ms: 10100}));
    f.render(100);
    assert.equal(f.m.tradeStates.get('A')[side].active.price, peak);
    assert.equal(f.m.tradeStates.get('A')[side].active.expires, 2100);
    assert.equal(f.render(2100).length, 0);
    assert.equal(f.m.tradeStates.get('A')[side].extreme, null);
    assert.equal(f.m.tradeStates.get('A')[side].frontier, null);
    f.book.trades = [trade(102, side, {last_trade_unix_ms: 13300})];
    f.render(3300);
    assert.equal(f.m.tradeStates.get('A')[side].active.price, 102);
    f.book.trades = [trade(102, opposite, {last_trade_unix_ms: 13400})];
    f.render(3400);
    f.book.trades = [trade(102, side, {last_trade_unix_ms: 13500})];
    f.render(3500);
    assert.equal(f.m.tradeStates.get('A')[side].active.price, 102);
  }
});

test('new prices during a queued buy sweep cannot make the arrow move backward', () => {
  const f = fixture();
  f.book.trades = [trade(101), trade(103)];
  f.render();
  f.book.trades.push(trade(102, 'buy', {last_trade_unix_ms: 10010}));
  f.render(30);
  assert.equal(f.m.tradeStates.get('A').buy.active.price, 102);
  f.render(60);
  assert.equal(f.m.tradeStates.get('A').buy.active.price, 103);
  f.book.trades.push(trade(101, 'buy', {last_trade_unix_ms: 10070, count: 2}));
  f.render(90);
  assert.equal(f.m.tradeStates.get('A').buy.active.price, 103);
});


test('a new trade after expiry resets the extreme even without a render at the deadline', () => {
  const f = fixture();
  f.book.trades = [trade(103)];
  f.render();
  f.book.trades = [trade(101, 'buy', {last_trade_unix_ms: 12010})];
  f.render(2010);
  assert.equal(f.m.tradeStates.get('A').buy.active.price, 101);
  assert.equal(f.m.tradeStates.get('A').buy.extreme.price, 101);
});
