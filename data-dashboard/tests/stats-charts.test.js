const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const context = vm.createContext({ Intl });
vm.runInContext(fs.readFileSync(require.resolve('../stats-charts.js'), 'utf8'), context);
const axis = context.roundChartAxis;

test('spread axis fits visible series and handles empty and zero selections', () => {
  const rows = [{ spread_bps_100: 3.2, spread_bps_1000: 72, spread_bps_10000: 150 }];
  const thresholds = [100, 1000, 10000];
  const scale = enabled => context.spreadChartAxis(rows, thresholds, enabled);
  assert.equal(scale([true, true, true]).max, 100);
  assert.equal(scale([true, false, false]).max, 4);
  assert.equal(scale([false, false, false]).max, 100);
  assert.equal(context.spreadChartAxis([{ spread_bps_100: 0 }], [100], [true]).max, 1);
  assert.equal(context.spreadChartAxis([{ spread_bps_100: null }], [100], [true]).max, 100);
});

test('notional axis starts at zero and contains every bar', () => {
  const result = axis([285279, 1100000, 0], true);
  assert.equal(result.min, 0);
  assert.equal(result.max, 1500000);
  assert.deepEqual(Array.from(result.ticks), [0, 500000, 1000000, 1500000]);
});

test('small prices have distinct round ticks that enclose the data', () => {
  const result = axis([0.020486, 0.020597]);
  assert.ok(result.min <= 0.020486);
  assert.ok(result.max >= 0.020597);
  assert.deepEqual(Array.from(result.ticks, result.format), ['0.02045', '0.0205', '0.02055', '0.0206']);
});

test('empty, zero and constant series have finite nonzero axis ranges', () => {
  for (const values of [[], [null, NaN], [0, 0], [0.02, 0.02]]) {
    for (const zeroBased of [false, true]) {
      const result = axis(values, zeroBased);
      assert.ok(Number.isFinite(result.min) && Number.isFinite(result.max));
      assert.ok(result.max > result.min);
      assert.ok(result.ticks.length >= 2 && result.ticks.length <= 8);
      assert.equal(new Set(result.ticks.map(result.format)).size, result.ticks.length);
    }
  }
});

function groupedDays(days, rows = []) {
  const end = new Date(Date.UTC(2026, 0, days)).toISOString().slice(0, 10);
  return context.hourlyChartBuckets(rows, '2026-01-01', end);
}

test('periods retain hourly detail or select the smallest allowed size below 200 bars', () => {
  assert.equal(groupedDays(8).bucketHours, 1);
  assert.equal(groupedDays(8).buckets.length, 192);
  assert.equal(groupedDays(12).bucketHours, 2);
  assert.equal(groupedDays(12).buckets.length, 144);
  assert.equal(groupedDays(20).bucketHours, 3);
  assert.equal(groupedDays(20).buckets.length, 160);
  // Three-hour periods would yield exactly 200 bars, not below 200.
  assert.equal(groupedDays(25).bucketHours, 4);
  const periods = [1, 2, 3, 4, 6, 8, 12, 24];
  for (let days = 9; days < 200; days++) {
    const result = groupedDays(days);
    const index = periods.indexOf(result.bucketHours);
    assert.ok(index > 0);
    assert.ok(result.buckets.length < 200);
    assert.ok(Math.ceil(result.hours / periods[index - 1]) >= 200);
  }
  assert.equal(groupedDays(365).bucketHours, 48);
  assert.equal(groupedDays(365).buckets.length, 183);
});

test('grouping sums volumes and independently averages available prices and spreads', () => {
  const row = (hour, fields) => ({ date: '2026-01-01', hour, ...fields });
  const result = groupedDays(20, [
    row(0, { notional: 100, base_volume: 2, buy_notional: 100, sell_notional: 0,
      start_price: 10, min_trade_price: 8, max_trade_price: 12, spread_bps_100: 2, avg_bbo_spread_bps: 1 }),
    row(1, { notional: 300, base_volume: 6, buy_notional: 0, sell_notional: 300,
      start_price: 20, min_trade_price: 18, max_trade_price: 22, spread_bps_100: 6, avg_bbo_spread_bps: 3 }),
    row(2, { notional: 0, base_volume: 0, start_price: null, spread_bps_100: NaN }),
    row(3, { notional: 50, start_price: 40, spread_bps_100: 0 }),
    { date: '2025-12-31', hour: 23, notional: 999 },
  ]);
  const first = result.buckets[0];
  assert.equal(first.notional, 400);
  assert.equal(first.base_volume, 8);
  assert.equal(first.buy_notional, 100);
  assert.equal(first.sell_notional, 300);
  assert.equal(first.start_price, 15);
  assert.equal(first.min_trade_price, 13);
  assert.equal(first.max_trade_price, 17);
  assert.equal(first.spread_bps_100, 4);
  assert.equal(first.avg_bbo_spread_bps, 2);
  assert.equal(first.spread_bps_1000, null);
  assert.equal(result.buckets[1].notional, 50);
  assert.equal(result.buckets[1].spread_bps_100, 0);
  assert.equal(result.buckets[2].notional, null);
  assert.equal(result.buckets[2].start_price, null);
  assert.equal(result.label(0), '2026-01-01 00:00 - 03:00');
});

test('periods divide UTC days and labels retain the date at midnight', () => {
  // Fifty days need eight-hour periods: six-hour periods would yield 200 bars.
  const partial = groupedDays(50, [{ date: '2026-02-19', hour: 23, notional: 7, start_price: 0.02 }]);
  assert.equal(partial.bucketHours, 8);
  assert.equal(partial.buckets.length, 150);
  assert.equal(partial.buckets.at(-1).notional, 7);
  assert.equal(partial.buckets.at(-1).start_price, 0.02);
  assert.equal(partial.label(partial.buckets.length - 1), '2026-02-19 16:00 - 2026-02-20 00:00');
});

test('grouped chart paths align with points and volume bars', () => {
  const cards = [];
  const ctx = vm.createContext({ Intl, window: { matchMedia: () => ({ matches: false }) },
    document: { createElement: () => ({ innerHTML: '', querySelectorAll: () => [] }) } });
  vm.runInContext(fs.readFileSync(require.resolve('../stats-charts.js'), 'utf8'), ctx);
  ctx.attachHourlyChartTooltip = () => {};
  const container = { clientWidth: 1200, replaceChildren() {}, append(card) { cards.push(card); } };
  const rows = Array.from({ length: 288 }, (_, hour) => ({
    date: new Date(Date.UTC(2026, 0, 1, hour)).toISOString().slice(0, 10),
    hour: hour % 24, notional: 10, start_price: 0.02, spread_bps_100: 5,
  }));
  ctx.renderSpreadCharts(container, rows, '2026-01-01', '2026-01-12', [true, false, false, false, false, false]);
  ctx.renderNotionalPriceChart(container, rows, '2026-01-01', '2026-01-12');
  assert.equal(cards.length, 2);
  for (const card of cards) {
    const path = card.innerHTML.match(/<path\b[^>]*\bd="([^"]*)"/)[1];
    const pathXs = [...path.matchAll(/[ML]([^, ]+),/g)].map(match => Number(match[1]));
    const dotXs = [...card.innerHTML.matchAll(/<circle\b[^>]*\bcx="([^"]+)"/g)].map(match => Number(match[1]));
    assert.equal(pathXs.length, 96);
    assert.deepEqual(pathXs, dotXs);
  }
  const bars = cards[1].innerHTML.match(/<g class="notional-bars"[^>]*>(.*?)<\/g>/)[1];
  assert.equal([...bars.matchAll(/<rect /g)].length, 96);
});


test('long ranges fit the viewport with fewer buckets and readable date ticks', () => {
  const start = '2026-06-20', end = '2026-08-10';
  for (const clientWidth of [320, 700, 1200]) {
    const layout = context.hourlyChartDimensions({ clientWidth });
    const grouped = context.hourlyChartBuckets([
      { date: start, hour: 0, notional: 10 },
      { date: end, hour: 23, notional: 20 },
    ], start, end, layout.maxBars);
    assert.ok(layout.width <= clientWidth);
    assert.ok(grouped.buckets.length < layout.maxBars);
    assert.ok(grouped.buckets.length < 156); // Previously eight-hour periods.
    assert.equal(grouped.buckets.reduce((sum, row) => sum + (row.notional ?? 0), 0), 30);
    assert.equal(grouped.buckets.at(-1).notional, 20);
    const step = context.hourlyChartTickStep(grouped.hours, grouped.bucketHours, layout.maxTicks);
    assert.ok(Math.ceil(grouped.hours / step) <= layout.maxTicks);
    assert.equal(step % 24, 0);
  }
});
