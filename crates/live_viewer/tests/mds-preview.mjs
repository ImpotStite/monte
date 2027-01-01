// Local design reference. No NATS connection or strategy control endpoint.
// Run: node crates/live_viewer/tests/mds-preview.mjs
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
const ui = new URL('../src/ui/', import.meta.url);
const read = (base, path) => readFileSync(new URL(path, base), 'utf8');
const styles = () => ['fonts.css', 'viewer.css'].map(name => read(ui, name)).join('\n');
const instruments = ['CRYSTAL.MONUSDC', 'HELLOTRADE.BTCUSDCP', 'KURU2.WETHUSDC', 'HYPERLIQUID.BTCUSDCP'];
const modes = ['Normal', 'ReducePosition', 'Stopped', 'Normal'];
const ages = [0, 5000, 12000, null];
function snapshot() {
  const now = Date.now();
  return {
    now_unix_ms: now, book_depth: 50,
    status: { connection: 'connected', message: 'design reference · simulated data' },
    available_instruments: instruments,
    strategies: instruments.map((instrument, i) => ({
      strategy_id: `Strategy:reference_${i}`, session_id: 'reference', sequence: now,
      mode: modes[i], received_unix_ms: ages[i] === null ? 0 : now - ages[i],
      positions: [{instrument, position: i ? -0.025 : 1200}],
      actors: [{actor_id: `actor_${i}`, instrument, valuation: 'USD', fair_value_number: 12.345, fair_value_is_valid: true}],
      feeds: [{instrument, valid: true}], pnl: [125.687, -12.348, 0, null][i],
      pnl_mark_valid: i !== 3, fair_value: 12.345, high_water_mark: 130, drawdown: 4.32,
      drawdown_reduce: 100, drawdown_shutdown: 200, fill_volume_quote: 12345.67,
      markouts: [0, 1, 2, 4, 8, 16, 32, 64, 128, 256].map((horizon_seconds, h) => ({horizon_seconds, markout_quote: [3.21, -1.5, 0][i % 3] * (h + 1)})),
      submit_actions_sent: 125, cancel_actions_sent: 120, fills: 5,
      active_orders: i ? [] : [{internal_order_id: 'reference-bid', instrument, side: 'buy', price: 12.33,
        quantity: 4000, remaining_quantity: 3000, filled_quantity: 1000, status: 'resting'}],
    })),
    books: instruments.map(instrument => ({instrument, valid: true, publisher_sequence: 100,
      mid: 12.345, spread_bps: 8.1, last_update_ns: now * 1e6,
      asks: Array.from({length: 8}, (_,i) => ({price: 12.35+i*.01, quantity: 100+i*27})),
      bids: Array.from({length: 8}, (_,i) => ({price: 12.34-i*.01, quantity: 120+i*31})),
      // Trades restart their fade every few seconds: a sell on the bid, a
      // buy on the offer, a buy at a level between two shown asks, and a
      // sell past the worst bid shown, which does not display.
      trades: [
        {side: 'sell', price: 12.34, quantity: 25 * (1 + Math.floor(now / 1000) % 4), count: 1 + Math.floor(now / 1000) % 4, last_trade_unix_ms: now - now % 1000},
        {side: 'buy', price: 12.35, quantity: 40, count: 2, last_trade_unix_ms: now - now % 1500},
        {side: 'buy', price: 12.365, quantity: 0.5, count: 1, last_trade_unix_ms: now - now % 2500},
        {side: 'sell', price: 12.0, quantity: 7, count: 1, last_trade_unix_ms: now - now % 1000},
      ],
      // The total inside the spread, switching side every 2.5 seconds.
      spread_trades: {side: Math.floor(now / 2500) % 2 ? 'sell' : 'buy', quantity: 1.5, count: 2, last_trade_unix_ms: now - now % 2500},
    })),
  };
}
function logLines() {
  return ['info', 'error', 'warn'].map((level, i) => ({id:i+1, level, timestamp_ns: Date.now()*1e6,
    text: ['Order acknowledged', 'Order rejected: quantity below minimum', 'Waiting for a book snapshot'][i]}));
}
function shell(theme, body, script = '') {
  return `<!doctype html><html lang="en" data-theme="${theme}"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>MDS viewer reference</title><style>${styles()}</style>${body}<script>${script}</script></html>`;
}
createServer((req, res) => {
  const url = new URL(req.url, 'http://127.0.0.1:8799');
  const theme = url.searchParams.get('theme') === 'light' ? 'light' : 'dark';
  if (url.pathname === '/events') {
    res.writeHead(200, {'Content-Type':'text/event-stream'});
    const send = () => res.write(`event: snapshot\ndata: ${JSON.stringify(snapshot())}\n\n`);
    send();
    res.write(`event: strategy_log\ndata: ${JSON.stringify({strategy_id:'Strategy:reference_0', lines:logLines()})}\n\n`);
    const timer = setInterval(send, 1000);
    req.on('close', () => clearInterval(timer));
    return;
  }
  if (url.pathname === '/strategy-log') {
    res.writeHead(200, {'Content-Type':'application/json'});
    res.end(JSON.stringify({lines:logLines()}));
    return;
  }
  res.writeHead(200, {'Content-Type':'text/html'});
  if (url.pathname === '/frame') {
    const width = url.searchParams.get('width') === '390' ? 390 : 1200;
    const height = url.searchParams.get('height') === '400' ? 400 : 650;
    const page = url.searchParams.get('page') === 'reference' ? 'reference' : 'viewer';
    res.end(`<!doctype html><title>MDS viewport check</title><body style="margin:0;background:#727285"><iframe title="${width}px viewer" style="border:0;width:${width}px;height:${height}px" src="/${page}?theme=${theme}&markets=CRYSTAL.MONUSDC&log=Strategy:reference_0"></iframe></body>`);
    return;
  }
  if (url.pathname === '/reference') {
    const badges = [['mode-badge','Normal'],['mode-badge','ReducePosition'],['mode-badge stopped','Stopped'],['mode-badge warn','Gapped'],['telemetry-badge telemetry-online','Online'],['telemetry-badge telemetry-stale','Stale'],['telemetry-badge telemetry-offline','Offline'],['telemetry-badge telemetry-unknown','Unknown']];
    res.end(shell(theme, `<body><main><h1>MDS viewer component reference</h1><p>Local adapters. Blue Online telemetry is a product exception.</p><section style="display:flex;flex-wrap:wrap;gap:16px">${badges.map(([cls,text])=>`<span class="${cls}">${text}</span>`).join('')}</section><p><button>Log</button> <button disabled>Disabled</button> <button class="active">Risk</button></p><p><label>Search <input placeholder="Search instruments"></label></p><p><label>Mode <select><option>ReducePosition</option></select></label></p><p><label><input type="checkbox" checked style="height:auto;min-width:0"> Follow</label></p><p id="font-check">Loading fonts</p></main></body>`, `document.fonts.ready.then(()=>{ document.getElementById('font-check').textContent = Array.from(document.fonts).map(f=>f.family+' '+f.weight+': '+f.status).join('; '); });`));
    return;
  }
  res.end(shell(theme, read(ui,'body.html').replace('class="read-only-tag" hidden','class="read-only-tag"'), ['strategy_chart.js', 'strategy_filters.js', 'ladder_motion.js', 'order_log.js', 'viewer.js'].map(name => read(ui, name)).join('\n')));
}).listen(8799, '127.0.0.1', () => console.log('MDS reference: http://127.0.0.1:8799/reference (theme=light|dark), /viewer, /frame?width=390&height=400'));
