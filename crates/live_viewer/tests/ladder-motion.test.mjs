import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const source = readFileSync(new URL('../src/ui/ladder_motion.js', import.meta.url), 'utf8');
function tracker(globals = {}) {
  const window = globals.window || {matchMedia: () => ({matches: false})};
  vm.runInNewContext(source, {window, ...globals});
  return new window.LadderMotion();
}
const book = (bid = 100, ask = 101) => ({valid: true,
  bids: Array.from({length: 12}, (_, i) => ({price: bid - i, quantity: 10})),
  asks: Array.from({length: 12}, (_, i) => ({price: ask + i, quantity: 10})),
});
const normal = (b, depth = 8) => ({
  upper: b.asks.slice(0, depth).map(row => ({...row, cls: 'ask-row'})).reverse(),
  lower: b.bids.slice(0, depth).map(row => ({...row, cls: 'bid-row'})),
});
// Most tests model sweeps: every level that leaves the book traded away.
// Cancelled levels pass `traded` without their prices.
const everyPrice = {has: () => true};
const layout = (m, b, now, depth = 8, traded = everyPrice) =>
  m.targetLayout('A', b, normal(b, depth), depth, now, traded);
const rows = view => [...view.upper, ...view.lower];
const rowAt = (view, price) => rows(view).find(row => row.price === price);

test('two removed offers leave two empty rows; improved bids fill them without revealing deeper bids', () => {
  const m = tracker();
  layout(m, book(), 0);
  const gap = layout(m, book(100, 103), 10);
  assert.equal(gap.held, true);
  assert.equal(rowAt(gap, 101).cls, 'emptied-row');
  assert.equal(rowAt(gap, 102).quantity, 0);
  assert.equal(rowAt(gap, 109), undefined);
  const filled = layout(m, book(102, 103), 200);
  assert.equal(rowAt(filled, 101).cls, 'bid-row');
  assert.equal(rowAt(filled, 102).cls, 'bid-row');
  assert.equal(rows(filled).filter(row => row.cls === 'bid-row').length, 10);
  assert.equal(rows(filled).filter(row => row.cls === 'ask-row').length, 6);
  assert.equal(rowAt(filled, 92), undefined);
  assert.equal(m.states.get('A').motion, null);
  assert.equal(m.nextDelay(200), 810);
});

test('offer-only move replaces empty rows in steps while bids stay visible', () => {
  const m = tracker();
  layout(m, book(), 0);
  layout(m, book(100, 103), 10);
  assert.equal(layout(m, book(100, 103), 1009).held, true);
  const first = layout(m, book(100, 103), 1010);
  assert.equal(first.recentering, true);
  assert.equal(rows(first).filter(row => row.cls === 'emptied-row').length, 1);
  assert.equal(rowAt(first, 100).cls, 'bid-row');
  assert.equal(layout(m, book(100, 103), 1060).held, undefined);
  const motion = m.states.get('A').motion;
  assert.equal(motion.direction, 1);
  layout(m, book(100, 103), 1100);
  assert.equal(m.states.get('A').motion.started, 1010);
});

test('bid-only move replaces empty bids without a row slide', () => {
  const m = tracker();
  layout(m, book(), 0);
  assert.equal(rowAt(layout(m, book(98, 101), 10), 100).cls, 'emptied-row');
  layout(m, book(98, 101), 1010);
  assert.equal(m.states.get('A').motion.direction, -1);
  assert.equal(m.states.get('A').motion.offsets, undefined);
  assert.equal(layout(m, book(98, 101), 1060).held, undefined);
});

test('updates do not reset the hold; a reversal cancels it', () => {
  const m = tracker();
  layout(m, book(), 0);
  layout(m, book(100, 103), 10);
  const changed = book(101, 104); changed.bids[0].quantity = 123;
  assert.equal(rowAt(layout(m, changed, 800), 101).quantity, 123);
  assert.equal(m.states.get('A').deadline, 1010);
  layout(m, book(), 900);
  assert.equal(m.states.get('A').deadline, null);
  assert.equal(m.states.get('A').motion, null);
});

test('large moves keep the hold; invalid data and depth changes reset', () => {
  const m = tracker();
  layout(m, book(), 0);
  const outside = layout(m, book(120, 121), 10);
  assert.equal(outside.held, true);
  assert.equal(rowAt(outside, 120).cls, 'bid-row');
  assert.equal(m.states.get('A').motion, null);
  layout(m, {...book(), valid: false}, 20);
  assert.equal(m.states.size, 0);
  layout(m, book(), 30);
  layout(m, book(100, 103), 40);
  assert.equal(layout(m, book(100, 103), 50, 4).held, undefined);
  assert.equal(m.states.get('A').motion, null);
});

test('a cleared side holds its empty rows before recentering', () => {
  const m = tracker();
  layout(m, book(), 0);
  const empty = {...book(), bids: []};
  const held = layout(m, empty, 10);
  assert.equal(held.lower.length, 8);
  assert.ok(held.lower.every(row => row.cls === 'emptied-row'));
  layout(m, empty, 1010);
  assert.equal(m.states.get('A').motion.label, 'Bids cleared');
});

test('new prices inserted during a hold keep their empty rows if removed again', () => {
  const m = tracker();
  layout(m, book(), 0);
  const improved = {...book(100, 103), bids: [{price: 100.5, quantity: 10}, ...book().bids]};
  layout(m, improved, 10);
  const next = layout(m, book(100, 103), 20);
  assert.equal(rowAt(next, 100.5).cls, 'emptied-row');
});

test('book movement without trades does not produce an arrow', () => {
  const m = tracker();
  const root = {querySelectorAll: () => [{dataset: {instrument: 'A'}}]};
  layout(m, book(), 0);
  layout(m, book(100, 103), 10);
  layout(m, book(100, 103), 1010);
  m.apply(root, null, String, 1010, 10000);
  assert.equal(m.tradeStates.size, 0);
  m.apply({querySelectorAll: () => []}, null, String, 1200, 10000);
  assert.equal(m.states.size, 0);
});

test('a complete visible offer wipe holds empty slots, then accepts at most N higher bids', () => {
  const m = tracker();
  layout(m, book(), 0);
  const wiped = book(100, 120);
  const empty = layout(m, wiped, 10);
  assert.equal(empty.held, true);
  assert.equal(empty.upper.length, 8);
  assert.ok(empty.upper.every(row => row.cls === 'emptied-row'));
  assert.equal(empty.outsideAsk, 120);
  assert.equal(rowAt(empty, 92), undefined);
  const improved = {...book(119, 120), bids: [...book(119, 120).bids, ...book().bids]};
  const filled = layout(m, improved, 700);
  assert.equal(filled.upper.length, 8);
  assert.ok(filled.upper.every(row => row.cls === 'bid-row'));
  assert.deepEqual(Array.from(filled.upper, row => row.price), [119, 118, 117, 116, 115, 114, 113, 112]);
  assert.deepEqual(Array.from(filled.lower, row => row.price), [100, 99, 98, 97, 96, 95, 94, 93]);
  assert.equal(rowAt(filled, 92), undefined);
  assert.equal(m.states.get('A').deadline, 1010);
  assert.equal(m.states.get('A').motion, null);
  const firstStep = layout(m, improved, 1010);
  assert.equal(firstStep.recentering, true);
  assert.equal(rows(firstStep).length, 16);
  const centered = layout(m, improved, 1410);
  assert.equal(centered.held, undefined);
  assert.deepEqual(rows(centered).map(row => row.price), rows(normal(improved)).map(row => row.price));
  assert.equal(m.states.get('A').motion.direction, 1);
});

test('a full visible bid wipe accepts at most N lower offers without revealing deeper asks', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = {...book(80, 81), asks: [...book(80, 81).asks, ...book().asks]};
  const held = layout(m, moved, 10);
  assert.equal(held.held, true);
  assert.deepEqual(Array.from(held.lower, row => row.price), [88, 87, 86, 85, 84, 83, 82, 81]);
  assert.deepEqual(Array.from(held.upper, row => row.price), [108, 107, 106, 105, 104, 103, 102, 101]);
  assert.equal(held.outsideBid, 80);
  assert.equal(rowAt(held, 109), undefined);
});


test('repeated renders do not advance steps and live quantities and targets update during recentering', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = {...book(119, 120), bids: [...book(119, 120).bids, ...book().bids]};
  layout(m, moved, 10);
  layout(m, moved, 1010);
  moved.bids[0].quantity = 123;
  const refresh = layout(m, moved, 1020);
  assert.equal(rowAt(refresh, 119).quantity, 123);
  assert.equal(rows(refresh).filter(row => row.cls === 'ask-row').length, 1);
  assert.equal(m.nextDelay(1020), 40);
  const reversed = book(99, 100);
  layout(m, reversed, 1060);
  assert.equal(m.states.get('A').recenter.end, 1410);
  const final = layout(m, reversed, 1410);
  assert.deepEqual(Array.from(rows(final), row => row.price), Array.from(rows(normal(reversed)), row => row.price));
  assert.equal(m.states.get('A').recenter, null);
});

test('reduced-motion preference skips row stepping but keeps the direction cue', () => {
  const m = tracker({window: {matchMedia: () => ({matches: true})}});
  layout(m, book(), 0);
  layout(m, book(119, 120), 10);
  assert.equal(layout(m, book(119, 120), 1010).held, undefined);
  assert.equal(m.states.get('A').recenter, null);
  assert.equal(m.states.get('A').motion.direction, 1);
});


test('a bid wipe drops missing old offers but retains gaps at the cleared bid prices', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = {...book(80, 101), asks: book().asks.filter(row => row.price !== 107 && row.price !== 108)};
  const held = layout(m, moved, 10);
  assert.equal(rowAt(held, 108), undefined);
  assert.equal(rowAt(held, 107), undefined);
  assert.equal(rowAt(held, 106).cls, 'ask-row');
  assert.equal(rowAt(held, 100).cls, 'emptied-row');
  assert.equal(rowAt(held, 93).cls, 'emptied-row');
  assert.equal(m.states.get('A').deadline, 1010);
});

test('an offer wipe drops missing old bids but retains gaps at cleared offer prices', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = {...book(100, 120), bids: book().bids.filter(row => row.price !== 93 && row.price !== 94)};
  const held = layout(m, moved, 10);
  assert.equal(rowAt(held, 93), undefined);
  assert.equal(rowAt(held, 94), undefined);
  assert.equal(rowAt(held, 95).cls, 'bid-row');
  assert.equal(rowAt(held, 101).cls, 'emptied-row');
  assert.equal(rowAt(held, 108).cls, 'emptied-row');
});

test('missing outer offers do not reappear as gray rows during recentering', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = {...book(80, 81), asks: [...book(80, 81).asks, ...book().asks]};
  layout(m, moved, 10);
  layout(m, moved, 1010);
  const truncated = book(80, 81);
  const view = layout(m, truncated, 1020);
  for (let price = 101; price <= 107; price++) {
    assert.equal(rowAt(view, price).cls, 'ask-row');
    assert.equal(rowAt(view, price).stale, true);
  }
  assert.equal(rowAt(view, 108), undefined);
  assert.ok(rows(view).filter(row => row.cls === 'ask-row').length > 0);
});


test('old bids remain through truncated updates, then refresh or disappear when covered', () => {
  const m = tracker();
  layout(m, book(), 0);
  const moved = book(119, 120);
  const held = layout(m, moved, 10);
  assert.equal(rows(held).length, 16);
  assert.equal(rowAt(held, 93).quantity, 10);
  assert.equal(rowAt(held, 93).stale, true);
  assert.equal(rowAt(held, 92), undefined);
  assert.equal(rowAt(layout(m, moved, 100), 93).quantity, 10);
  const covered = {...moved, bids: [...moved.bids, {price: 93, quantity: 42}, {price: 90, quantity: 1}]};
  const refreshed = layout(m, covered, 200);
  assert.equal(rowAt(refreshed, 93).quantity, 42);
  assert.equal(rowAt(refreshed, 93).stale, undefined);
  assert.equal(rowAt(refreshed, 94), undefined);
  assert.equal(rowAt(layout(m, moved, 300), 94), undefined);
  assert.equal(rowAt(layout(m, moved, 300), 93).quantity, 42);
  layout(m, moved, 1010);
  layout(m, moved, 1410);
  assert.equal(m.states.get('A').memory.has(93), false);
});

test('an empty or invalid book clears remembered quantities', () => {
  const m = tracker();
  layout(m, book(), 0);
  layout(m, book(119, 120), 10);
  const cleared = layout(m, {...book(119, 120), bids: []}, 100);
  assert.ok(rows(cleared).every(row => row.cls !== 'bid-row'));
  layout(m, {...book(), valid: false}, 200);
  assert.equal(m.states.size, 0);
  assert.equal(rowAt(layout(m, book(119, 120), 300), 93), undefined);
});


const display = (m, b, now, depth = 8, traded = everyPrice) =>
  m.layout('A', b, normal(b, depth), depth, now, traded);

test('five offers disappear inside first, paired with four new bids at 30 ms intervals', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(104, 106);
  for (let step = 0; step < 5; step++) {
    const view = display(m, moved, 10 + step * 30);
    for (let price = 101; price <= 105; price++) {
      const removed = price <= 101 + step;
      assert.equal(rowAt(view, price).cls, removed
        ? price <= 104 ? 'bid-row' : 'emptied-row' : 'ask-row');
    }
    assert.equal(rowAt(view, 93).cls, 'bid-row');
    assert.equal(rows(view).length, 16);
    assert.equal(m.states.get('A').deadline, 1010);
  }
  assert.equal(m.states.get('A').sweep, null);
});

test('downward moves remove best bids first and insert lower offers in pairs', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(95, 97);
  for (let step = 0; step < 5; step++) {
    const view = display(m, moved, 10 + step * 30);
    for (let price = 96; price <= 100; price++) {
      assert.equal(rowAt(view, price).cls, price >= 100 - step
        ? price >= 97 ? 'ask-row' : 'emptied-row' : 'bid-row');
    }
    assert.equal(rowAt(view, 108).cls, 'ask-row');
  }
});

test('new snapshots refresh quantities and retarget the active steps without extending them', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(104, 106);
  display(m, moved, 10);
  moved.bids.find(row => row.price === 101).quantity = 123;
  const repeated = display(m, moved, 20);
  assert.equal(rowAt(repeated, 101).quantity, 123);
  assert.equal(rowAt(repeated, 102).cls, 'ask-row');
  assert.equal(m.nextDelay(20), 20);
  const next = book(106, 108);
  display(m, next, 40);
  assert.equal(m.states.get('A').sweep.end, 190);
  const finished = display(m, next, 190);
  for (let price = 101; price <= 106; price++) assert.equal(rowAt(finished, price).cls, 'bid-row');
  assert.equal(m.states.get('A').sweep, null);
  assert.equal(m.states.get('A').deadline, 1010);
});

test('reversal, invalid data, depth changes, and reduced motion cancel update steps', () => {
  for (const reset of ['reversal', 'invalid', 'depth']) {
    const m = tracker();
    display(m, book(), 0);
    display(m, book(104, 106), 10);
    const next = reset === 'invalid' ? {...book(), valid: false} : book();
    const view = display(m, next, 20, reset === 'depth' ? 4 : 8);
    assert.equal(view.held, undefined);
    assert.ok(!m.states.get('A')?.sweep);
  }
  const m = tracker({window: {matchMedia: () => ({matches: true})}});
  display(m, book(), 0);
  const view = display(m, book(104, 106), 10);
  assert.equal(rowAt(view, 104).cls, 'bid-row');
  assert.equal(rowAt(view, 105).cls, 'emptied-row');
  assert.equal(m.states.get('A').sweep, null);
});

test('a full wipe completes promptly without drawing crossed prices', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(119, 120);
  for (let now = 10; now <= 190; now += 30) {
    const view = display(m, moved, now);
    const bids = rows(view).filter(row => row.cls === 'bid-row').map(row => row.price);
    const asks = rows(view).filter(row => row.cls === 'ask-row').map(row => row.price);
    assert.ok(!asks.length || Math.max(...bids) < Math.min(...asks));
    assert.equal(rowAt(view, 93).quantity, 10);
  }
  assert.equal(m.states.get('A').sweep, null);
  const step = display(m, moved, 1010);
  assert.equal(step.recentering, true);
  assert.equal(rows(step).length, 16);
});


test('slow rendering schedules overdue sweep, hold, and recenter steps immediately', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(104, 106);
  display(m, moved, 10);
  assert.equal(m.nextDelay(45), 1);
  assert.equal(rowAt(display(m, moved, 46), 102).cls, 'bid-row');
  display(m, moved, 190);
  assert.equal(m.nextDelay(1020), 1);
  display(m, moved, 1021);
  assert.equal(m.nextDelay(1080), 1);
  display(m, moved, 1500);
  assert.equal(m.nextDelay(2100), null);
});


test('inserted prices and empty rows stay within sixteen slots throughout hold and recenter', () => {
  const m = tracker();
  display(m, book(), 0);
  const moved = book(99.5, 101.5);
  moved.asks = Array.from({length: 24}, (_, i) => ({price: 101.5 + i * 0.25, quantity: 1}));
  moved.bids = Array.from({length: 24}, (_, i) => ({price: 99.5 - i * 0.25, quantity: 1}));
  for (const now of [10, 40, 70, 100, 190, 500, 1010, 1060, 1110, 1210, 1410]) {
    const view = display(m, moved, now);
    assert.ok(rows(view).length <= 16, `at ${now}: ${rows(view).length} rows`);
    assert.ok(view.upper.length <= 8);
    assert.ok(view.lower.length <= 8);
  }
});

const emptied = view => rows(view).filter(row => row.cls === 'emptied-row').map(row => row.price);
const none = new Set();

test('cancelled offers leave no empty rows; deeper offers keep the row count', () => {
  const m = tracker();
  layout(m, book(), 0, 8, none);
  const held = layout(m, book(100, 103), 10, 8, none);
  assert.equal(held.held, true);
  assert.deepEqual(emptied(held), []);
  assert.deepEqual(Array.from(held.upper, row => row.price), [110, 109, 108, 107, 106, 105, 104, 103]);
  assert.deepEqual(Array.from(held.lower, row => row.price), [100, 99, 98, 97, 96, 95, 94, 93]);
});

test('of two removed offers, only the one that traded keeps an empty row', () => {
  const m = tracker();
  layout(m, book(), 0, 8, none);
  const held = layout(m, book(100, 103), 10, 8, new Set([101]));
  assert.deepEqual(emptied(held), [101]);
  assert.equal(rowAt(held, 102), undefined);
  assert.equal(held.upper.length, 8);
});

test('a cancelled visible side is not held as wiped and recenters without empty rows', () => {
  const m = tracker();
  layout(m, book(), 0, 8, none);
  const moved = layout(m, book(100, 120), 10, 8, none);
  // The new best offer is outside the held range, so it recenters at once.
  assert.equal(moved.recentering, true);
  for (const now of [10, 60, 110, 200, 300, 420]) {
    assert.deepEqual(emptied(layout(m, book(100, 120), now, 8, none)), [], `at ${now} ms`);
  }
});

test('the displayed ladder shows no empty rows while a venue requotes', () => {
  const m = tracker();
  let now = 0;
  display(m, book(), now, 8, none);
  // Best prices move every 200 ms through cancels, never through trades.
  for (const [bid, ask] of [[99, 101], [99, 102], [100, 102], [98, 101], [100, 103], [100, 101]]) {
    for (let step = 0; step < 200; step += 30) {
      now += 30;
      assert.deepEqual(emptied(display(m, book(bid, ask), now, 8, none)), [], `${bid}/${ask} at ${now} ms`);
    }
  }
});
