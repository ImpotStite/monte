import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const source = readFileSync(new URL('../src/ui/viewer.js', import.meta.url), 'utf8');
function page() {
  const strategy = {active_orders: []};
  const context = vm.createContext({strategies: new Map([['example', strategy]]), escapeHtml: String,
    now: 1000, currentViewerUnixMs() { return context.now; }, maxLevels: 15, serverBookDepth: 50});
  for (const [start, end] of [
    ['function canonicalInstrument(', 'function applySnapshot('],
    ['function renderOrderTotals(', 'const ORDER_STATE_ORDER'],
    ['const ORDER_STATE_ORDER', 'function formatPrice('],
    ['function formatPrice(', 'function initialMaxLevels('],
  ]) vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  return {context, strategy};
}
const order = (overrides = {}) => ({
  internal_order_id: 'order-1', instrument: 'TEST.USD', side: 'buy', price: 10,
  quantity: 4000, remaining_quantity: 4000, filled_quantity: 0, status: 'resting', ...overrides,
});
const levels = context => context.orderLevelsForInstrument('TEST.USD');
const render = context => context.renderOrderLevel(levels(context).get('buy|10'), 0);

test('partial fills remain beside the remaining quantity until cancel acknowledgement', () => {
  const {context, strategy} = page();
  const bid = order();
  strategy.active_orders = [bid];
  assert.doesNotMatch(render(context), /order-filled-qty/);
  bid.remaining_quantity = 3000;
  bid.filled_quantity = 1000;
  assert.match(render(context), /order-qty[^>]*>.*3000.*order-fill-separator.*\/.*order-filled-qty[^>]*>.*1000/);
  assert.match(context.renderOrderTotals(levels(context)), /1 ord 3000 qty/);
  bid.remaining_quantity = 2500;
  bid.filled_quantity = 1500;
  bid.status = 'pending_cancel';
  assert.match(render(context), /order-pending-cancel.*order-cancel-box.*2500.*order-filled-qty[^>]*>.*1500/);
  strategy.active_orders = [];
  assert.equal(levels(context).size, 0);
  strategy.active_orders = [order({internal_order_id: 'replacement'})];
  assert.doesNotMatch(render(context), /order-filled-qty/);
});

test('fills stay on the correct price, side, instrument and order state', () => {
  const {context, strategy} = page();
  strategy.active_orders = [
    order({remaining_quantity: 3000, filled_quantity: 1000}),
    order({internal_order_id: 'submitted', status: 'submitted'}),
    order({internal_order_id: 'ask', side: 'sell', filled_quantity: 200}),
    order({internal_order_id: 'other-price', price: 9, filled_quantity: 300}),
    order({internal_order_id: 'other-instrument', instrument: 'OTHER.USD', filled_quantity: 400}),
  ];
  const result = levels(context);
  assert.equal(result.size, 3);
  assert.equal(result.get('buy|10').states.resting.filledQuantity, 1000);
  assert.equal(result.get('buy|10').states.submitted.filledQuantity, 0);
  assert.equal(result.get('sell|10').states.resting.filledQuantity, 200);
  assert.equal(result.get('buy|9').states.resting.filledQuantity, 300);
  strategy.active_orders.shift();
  assert.doesNotMatch(render(context), /order-filled-qty/);
});

test('neighbouring ticks of a very low price stay apart', () => {
  const {context, strategy} = page();
  strategy.active_orders = [order({price: 0.0000039201})];
  assert.deepEqual([...levels(context).keys()], ['buy|0.0000039201']);
  assert.equal(context.formatPrice(0.0000039202), '0.0000039202');
  assert.equal(context.formatPrice(0.00012345), '0.00012345');
  assert.equal(context.formatPrice(0), '0');
});

test('filled quantities contribute decimal precision and missing or invalid values are ignored', () => {
  const {context, strategy} = page();
  strategy.active_orders = [order({remaining_quantity: 3, filled_quantity: 0.125})];
  const quantities = context.orderLevelQuantities(levels(context));
  assert.equal(context.maxFractionDigits(quantities, context.formatQuantity), 3);
  for (const filled_quantity of [undefined, null, NaN, Infinity, -1]) {
    strategy.active_orders = [order({filled_quantity})];
    assert.doesNotMatch(render(context), /order-filled-qty/);
  }
});

test('full fills fade for three seconds without restarting on a new snapshot', () => {
  const {context, strategy} = page();
  strategy.timestamp_ns = 1e9;
  strategy.received_unix_ms = 1000;
  strategy.recently_filled_orders = [order({status: 'filled', remaining_quantity: 0,
    filled_quantity: 4000, updated_timestamp: 1e9})];
  assert.match(render(context), /animation-delay:-0ms.*order-qty[^>]*>.*>0<.*order-filled-qty[^>]*>.*4000/);
  assert.match(context.renderOrderTotals(levels(context)), /0 ord 0 qty/);
  context.now = 2500;
  assert.match(render(context), /animation-delay:-1500ms/);
  strategy.timestamp_ns = 2e9;
  strategy.received_unix_ms = 2000;
  assert.match(render(context), /animation-delay:-1500ms/);
  context.now = 3999;
  assert.equal(levels(context).size, 1);
  context.now = 4000;
  assert.equal(levels(context).size, 0);
});

test('full fills keep their price row and do not fade a replacement order', () => {
  const {context, strategy} = page();
  strategy.timestamp_ns = 1e9;
  strategy.received_unix_ms = 1000;
  strategy.recently_filled_orders = [order({status: 'filled', remaining_quantity: 0,
    filled_quantity: 4000, updated_timestamp: 1e9})];
  const book = {asks: [{price: 11, quantity: 100}], bids: [{price: 9, quantity: 100}]};
  assert.match(context.renderBookRows(book, levels(context)), /order-full-fill/);
  strategy.active_orders = [order({internal_order_id: 'replacement'})];
  assert.match(render(context), /order-stack.*order-entry.*4000.*order-full-fill/);
  context.now = 4000;
  assert.doesNotMatch(render(context), /order-full-fill|order-filled-qty/);
  assert.equal(levels(context).get('buy|10').quantity, 4000);
});

test('the expanded ladder keeps the prices of an uneven book', () => {
  const {context, strategy} = page();
  context.marketChartHistory = {byInstrument: new Map([['TEST.USD', {tickSize: 0.0029}]])};
  const book = {
    asks: [{price: 1.0021, quantity: 5}, {price: 1.0052, quantity: 5}],
    bids: [{price: 0.9991, quantity: 5}, {price: 0.9962, quantity: 5}],
  };
  strategy.active_orders = [order({price: 0.9962})];
  const html = context.renderBookRows(book, levels(context), 'TEST.USD', {contiguousTicks: true});
  const shown = [...html.matchAll(/class="(?:ask|bid)-row" data-price="([^"]+)"/g)].map(match => Number(match[1]));
  assert.deepEqual(shown, [1.0052, 1.0021, 0.9991, 0.9962]);
  assert.match(html, /order-qty[^>]*>.*4000/);
});
