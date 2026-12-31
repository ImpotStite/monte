#!/usr/bin/env node
/**
 * Build the static interactive LiveViewer demo in `demo/live-viewer/`.
 *
 * Assembles `demo/live-viewer/index.html` directly from the production Rust
 * LiveViewer UI sources (`crates/live_viewer/src/ui/*`) plus an in-browser EventSource/fetch
 * replay & strategy simulator shim, and generates `demo/live-viewer/data.json`
 * with 15 seconds of real market data across 6 representative instruments and
 * initial configs for 6 strategies trading them.
 *
 * Usage:
 *   node scripts/build_live_viewer_demo.mjs              # rebuild HTML from UI sources (and keep data.json)
 *   node scripts/build_live_viewer_demo.mjs --resim      # refresh strategy configs/history over existing market data + rebuild HTML
 *   node scripts/build_live_viewer_demo.mjs --capture    # capture fresh 15s live market data + rebuild data.json & HTML
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..");
const UI_DIR = path.join(REPO_ROOT, "crates/live_viewer/src/ui");
const OUT_DIR = path.join(REPO_ROOT, "demo/live-viewer");

const INSTRUMENTS = [
  "BINANCE.BTCUSDTP",
  "BINANCE.ETHUSDT",
  "COINBASE.SOLUSD",
  "HYPERLIQUID.HYPEUSDCP",
  "LIGHTER.MONUSDCP",
  "OKX.ZECUSDTP",
];

const DEPTH = 15;
const DURATION_MS = 15000;
const TICK_MS = 200; // 5 Hz, matching LiveViewer's snapshot rate
const TOTAL_FRAMES = Math.round(DURATION_MS / TICK_MS); // 75 frames
const WARMUP_MS = 3500;

const STRATEGY_SPECS = [
  {
    strategy_id: "Strategy:btc_perp_mm",
    prod_strategy_id: 1,
    instrument: "BINANCE.BTCUSDTP",
    exchange: "BINANCE",
    mode: "Normal",
    initial_pnl: 3684.1,
    high_water_mark: 3722.0,
    drawdown_reduce: 500,
    drawdown_shutdown: 1000,
    initial_pos: 0.185,
    quote_size: 0.045,
    fill_size: 0.018,
    tick_size: 0.1,
    initial_fills: 312,
    initial_submits: 4820,
    initial_cancels: 4504,
    initial_rejects: 2,
    initial_cancel_rejects: 14,
    initial_volume: 1_942_500,
    fee_bps: -0.5,
    alpha_phase: 0.3,
    alpha_bps: 0.65,
    fill_interval_ticks: 12,
    fill_offset_ticks: 5,
    markout_base: [37.08, 48.04, 62.56, 79.7, 92.42, 104.18],
  },
  {
    strategy_id: "Strategy:eth_spot_mm",
    prod_strategy_id: 2,
    instrument: "BINANCE.ETHUSDT",
    exchange: "BINANCE",
    mode: "Normal",
    initial_pnl: 2250.05,
    high_water_mark: 2284.0,
    drawdown_reduce: 400,
    drawdown_shutdown: 800,
    initial_pos: -4.8,
    quote_size: 1.4,
    fill_size: 0.55,
    tick_size: 0.01,
    initial_fills: 248,
    initial_submits: 3690,
    initial_cancels: 3438,
    initial_rejects: 1,
    initial_cancel_rejects: 9,
    initial_volume: 1_128_400,
    fee_bps: 0.0,
    alpha_phase: 1.4,
    alpha_bps: 0.85,
    fill_interval_ticks: 14,
    fill_offset_ticks: 9,
    markout_base: [18.82, 26.52, 35.68, 43.8, 53.7, 62.04],
  },
  {
    strategy_id: "Strategy:sol_spot_mm",
    prod_strategy_id: 3,
    instrument: "COINBASE.SOLUSD",
    exchange: "COINBASE",
    mode: "ReducePosition",
    initial_pnl: -128.07,
    high_water_mark: 82.0,
    drawdown_reduce: 300,
    drawdown_shutdown: 600,
    initial_pos: 145.0,
    quote_size: 28.0,
    fill_size: 12.5,
    tick_size: 0.01,
    initial_fills: 164,
    initial_submits: 2140,
    initial_cancels: 1972,
    initial_rejects: 0,
    initial_cancel_rejects: 6,
    initial_volume: 486_200,
    fee_bps: 0.5,
    alpha_phase: 2.5,
    alpha_bps: 1.1,
    fill_interval_ticks: 17,
    fill_offset_ticks: 12,
    markout_base: [-2.84, -4.56, -6.3, -9.0, -11.68, -14.24],
  },
  {
    strategy_id: "Strategy:hype_perp_mm",
    prod_strategy_id: 4,
    instrument: "HYPERLIQUID.HYPEUSDCP",
    exchange: "HYPERLIQUID",
    mode: "Normal",
    initial_pnl: 438.08,
    high_water_mark: 468.0,
    drawdown_reduce: 250,
    drawdown_shutdown: 500,
    initial_pos: -310.0,
    quote_size: 42.0,
    fill_size: 18.0,
    tick_size: 0.001,
    initial_fills: 193,
    initial_submits: 2840,
    initial_cancels: 2644,
    initial_rejects: 3,
    initial_cancel_rejects: 11,
    initial_volume: 615_900,
    fee_bps: -0.2,
    alpha_phase: 3.7,
    alpha_bps: 1.35,
    fill_interval_ticks: 15,
    fill_offset_ticks: 4,
    markout_base: [3.9, 6.24, 9.78, 12.84, 16.2, 18.9],
  },
  {
    strategy_id: "Strategy:mon_perp_mm",
    prod_strategy_id: 5,
    instrument: "LIGHTER.MONUSDCP",
    exchange: "LIGHTER",
    mode: "Normal",
    initial_pnl: 2568.13,
    high_water_mark: 2598.0,
    drawdown_reduce: 300,
    drawdown_shutdown: 600,
    initial_pos: 185000.0,
    quote_size: 45000.0,
    fill_size: 22000.0,
    tick_size: 0.00001,
    initial_fills: 284,
    initial_submits: 3920,
    initial_cancels: 3632,
    initial_rejects: 1,
    initial_cancel_rejects: 5,
    initial_volume: 1_214_800,
    fee_bps: 0.0,
    alpha_phase: 4.9,
    alpha_bps: 1.8,
    fill_interval_ticks: 14,
    fill_offset_ticks: 8,
    markout_base: [22.48, 31.72, 40.84, 52.96, 63.7, 74.4],
  },
  {
    strategy_id: "Strategy:zec_perp_mm",
    prod_strategy_id: 6,
    instrument: "OKX.ZECUSDTP",
    exchange: "OKX",
    mode: "Normal",
    initial_pnl: 1582.12,
    high_water_mark: 1624.0,
    drawdown_reduce: 350,
    drawdown_shutdown: 700,
    initial_pos: 16.5,
    quote_size: 3.2,
    fill_size: 1.4,
    tick_size: 0.01,
    initial_fills: 219,
    initial_submits: 3120,
    initial_cancels: 2898,
    initial_rejects: 0,
    initial_cancel_rejects: 8,
    initial_volume: 892_300,
    fee_bps: -0.3,
    alpha_phase: 5.8,
    alpha_bps: 0.95,
    fill_interval_ticks: 13,
    fill_offset_ticks: 6,
    markout_base: [12.96, 18.48, 25.62, 33.0, 40.86, 48.34],
  },
];

function roundNum(value, decimals) {
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

function roundQty(q) {
  return Number(Number(q).toPrecision(8));
}

class LiveBook {
  constructor(instrument) {
    this.instrument = instrument;
    this.bids = new Map();
    this.asks = new Map();
    this.initialized = false;
    this.seq = 10000;
    this.updateCount = 0;
    this.trades = [];
  }

  setSnapshot(bids, asks) {
    this.bids.clear();
    this.asks.clear();
    for (const [p, q] of bids) {
      const pf = Number(p), qf = Number(q);
      if (pf > 0 && qf > 0) this.bids.set(pf, qf);
    }
    for (const [p, q] of asks) {
      const pf = Number(p), qf = Number(q);
      if (pf > 0 && qf > 0) this.asks.set(pf, qf);
    }
    this.initialized = this.bids.size > 0 && this.asks.size > 0;
    this.seq++;
    this.updateCount++;
  }

  applyDelta(bids, asks) {
    for (const [p, q] of bids) {
      const pf = Number(p), qf = Number(q);
      if (!Number.isFinite(pf) || pf <= 0) continue;
      if (qf <= 0) this.bids.delete(pf);
      else this.bids.set(pf, qf);
    }
    for (const [p, q] of asks) {
      const pf = Number(p), qf = Number(q);
      if (!Number.isFinite(pf) || pf <= 0) continue;
      if (qf <= 0) this.asks.delete(pf);
      else this.asks.set(pf, qf);
    }
    if (this.bids.size > 0 && this.asks.size > 0) {
      const topBid = Math.max(...this.bids.keys());
      const topAsk = Math.min(...this.asks.keys());
      if (topBid >= topAsk) {
        for (const p of [...this.bids.keys()]) {
          if (p >= topAsk) this.bids.delete(p);
        }
      }
    }
    this.seq++;
    this.updateCount++;
  }

  applyBbo(bid, ask) {
    if (bid && Number(bid.px) > 0 && Number(bid.sz) > 0) {
      const bp = Number(bid.px), bq = Number(bid.sz);
      for (const p of [...this.bids.keys()]) {
        if (p > bp) this.bids.delete(p);
      }
      this.bids.set(bp, bq);
    }
    if (ask && Number(ask.px) > 0 && Number(ask.sz) > 0) {
      const ap = Number(ask.px), aq = Number(ask.sz);
      for (const p of [...this.asks.keys()]) {
        if (p < ap) this.asks.delete(p);
      }
      this.asks.set(ap, aq);
    }
    this.seq++;
    this.updateCount++;
  }

  addTrade(tsMs, side, price, qty) {
    const pf = Number(price), qf = Number(qty);
    if (pf > 0 && qf > 0 && (side === "buy" || side === "sell")) {
      this.trades.push({ tsMs, side, price: pf, qty: qf });
    }
  }

  snapshot(depth = DEPTH) {
    const b = [...this.bids.entries()]
      .sort((a, c) => c[0] - a[0])
      .slice(0, depth)
      .map(([p, q]) => [p, roundQty(q)]);
    const a = [...this.asks.entries()]
      .sort((a, c) => a[0] - c[0])
      .slice(0, depth)
      .map(([p, q]) => [p, roundQty(q)]);
    return { b, a, s: this.seq };
  }
}

async function captureMarketData() {
  const books = Object.fromEntries(INSTRUMENTS.map((inst) => [inst, new LiveBook(inst)]));
  let captureStartMs = null;
  const sockets = [];

  function connect(name, url, onOpen, onMsg) {
    const ws = new WebSocket(url);
    ws.onopen = () => onOpen && onOpen(ws);
    ws.onmessage = (ev) => {
      try {
        onMsg(JSON.parse(ev.data));
      } catch {
        // ignore malformed frames
      }
    };
    ws.onerror = (e) => console.error(`[${name}] ws error:`, e.message || e.type);
    sockets.push(ws);
    return ws;
  }

  let okxCtVal = 0.01;
  try {
    const res = await fetch("https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId=ZEC-USDT-SWAP");
    const json = await res.json();
    if (json?.data?.[0]?.ctVal) okxCtVal = Number(json.data[0].ctVal);
  } catch {
    // default 0.01
  }

  connect(
    "BINANCE.BTCUSDTP",
    "wss://fstream.binance.com/stream?streams=btcusdt@depth20@100ms/btcusdt@trade",
    null,
    (msg) => {
      const b = books["BINANCE.BTCUSDTP"];
      if (msg.stream?.includes("depth20")) {
        b.setSnapshot(msg.data.b || [], msg.data.a || []);
      } else if (msg.stream?.includes("trade")) {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          b.addTrade(now, msg.data.m ? "sell" : "buy", msg.data.p, msg.data.q);
        }
      }
    }
  );

  connect(
    "BINANCE.ETHUSDT",
    "wss://data-stream.binance.vision/stream?streams=ethusdt@depth20@100ms/ethusdt@trade",
    null,
    (msg) => {
      const b = books["BINANCE.ETHUSDT"];
      if (msg.stream?.includes("depth20")) {
        b.setSnapshot(msg.data.bids || [], msg.data.asks || []);
      } else if (msg.stream?.includes("trade")) {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          b.addTrade(now, msg.data.m ? "sell" : "buy", msg.data.p, msg.data.q);
        }
      }
    }
  );

  connect(
    "COINBASE.SOLUSD",
    "wss://ws-feed.exchange.coinbase.com",
    (ws) => {
      ws.send(JSON.stringify({
        type: "subscribe",
        product_ids: ["SOL-USD"],
        channels: ["level2_batch", "matches"],
      }));
    },
    (msg) => {
      const b = books["COINBASE.SOLUSD"];
      if (msg.type === "snapshot") {
        b.setSnapshot(msg.bids || [], msg.asks || []);
      } else if (msg.type === "l2update") {
        const bids = [], asks = [];
        for (const [side, px, sz] of msg.changes || []) {
          if (side === "buy") bids.push([px, sz]);
          else if (side === "sell") asks.push([px, sz]);
        }
        b.applyDelta(bids, asks);
      } else if (msg.type === "match") {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          const aggressor = msg.side === "buy" ? "sell" : "buy";
          b.addTrade(now, aggressor, msg.price, msg.size);
        }
      }
    }
  );

  connect(
    "HYPERLIQUID.HYPEUSDCP",
    "wss://api.hyperliquid.xyz/ws",
    (ws) => {
      ws.send(JSON.stringify({ method: "subscribe", subscription: { type: "l2Book", coin: "HYPE" } }));
      ws.send(JSON.stringify({ method: "subscribe", subscription: { type: "bbo", coin: "HYPE" } }));
      ws.send(JSON.stringify({ method: "subscribe", subscription: { type: "trades", coin: "HYPE" } }));
    },
    (msg) => {
      const b = books["HYPERLIQUID.HYPEUSDCP"];
      if (msg.channel === "l2Book" && msg.data?.levels) {
        const [rawBids, rawAsks] = msg.data.levels;
        b.setSnapshot(
          (rawBids || []).map((l) => [l.px, l.sz]),
          (rawAsks || []).map((l) => [l.px, l.sz])
        );
      } else if (msg.channel === "bbo" && Array.isArray(msg.data?.bbo)) {
        b.applyBbo(msg.data.bbo[0], msg.data.bbo[1]);
      } else if (msg.channel === "trades" && Array.isArray(msg.data)) {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          for (const t of msg.data) {
            if (t.time && t.time < captureStartMs - 500) continue;
            b.addTrade(now, t.side === "B" ? "buy" : "sell", t.px, t.sz);
          }
        }
      }
    }
  );

  connect(
    "LIGHTER.MONUSDCP",
    "wss://mainnet.zklighter.elliot.ai/stream?readonly=true",
    (ws) => {
      ws.send(JSON.stringify({ type: "subscribe", channel: "order_book/91" }));
      ws.send(JSON.stringify({ type: "subscribe", channel: "trade/91" }));
    },
    (msg) => {
      const b = books["LIGHTER.MONUSDCP"];
      if (msg.type === "subscribed/order_book" && msg.order_book) {
        b.setSnapshot(
          (msg.order_book.bids || []).map((l) => [l.price, l.size]),
          (msg.order_book.asks || []).map((l) => [l.price, l.size])
        );
      } else if (msg.type === "update/order_book" && msg.order_book) {
        b.applyDelta(
          (msg.order_book.bids || []).map((l) => [l.price, l.size]),
          (msg.order_book.asks || []).map((l) => [l.price, l.size])
        );
      } else if (msg.type === "update/trade" && Array.isArray(msg.trades)) {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          for (const t of msg.trades) {
            b.addTrade(now, t.is_maker_ask ? "buy" : "sell", t.price, t.size);
          }
        }
      }
    }
  );

  connect(
    "OKX.ZECUSDTP",
    "wss://ws.okx.com/ws/v5/public",
    (ws) => {
      ws.send(JSON.stringify({
        op: "subscribe",
        args: [
          { channel: "books", instId: "ZEC-USDT-SWAP" },
          { channel: "trades", instId: "ZEC-USDT-SWAP" },
        ],
      }));
    },
    (msg) => {
      const b = books["OKX.ZECUSDTP"];
      if (msg.arg?.channel === "books" && Array.isArray(msg.data) && msg.data[0]) {
        const d = msg.data[0];
        const mapLvl = (arr) => (arr || []).map(([px, sz]) => [px, Number(sz) * okxCtVal]);
        if (msg.action === "snapshot") b.setSnapshot(mapLvl(d.bids), mapLvl(d.asks));
        else b.applyDelta(mapLvl(d.bids), mapLvl(d.asks));
      } else if (msg.arg?.channel === "trades" && Array.isArray(msg.data)) {
        const now = Date.now();
        if (captureStartMs && now >= captureStartMs) {
          for (const t of msg.data) {
            b.addTrade(now, t.side, t.px, Number(t.sz) * okxCtVal);
          }
        }
      }
    }
  );

  console.log(`Warming up 6 live exchange WebSockets for ${WARMUP_MS}ms...`);
  await new Promise((r) => setTimeout(r, WARMUP_MS));

  for (const inst of INSTRUMENTS) {
    const b = books[inst];
    if (!b.initialized) {
      throw new Error(`Instrument ${inst} failed to initialize during warmup`);
    }
  }

  captureStartMs = Date.now();
  console.log(`Capturing ${TOTAL_FRAMES} frames (${DURATION_MS / 1000}s @ ${1000 / TICK_MS}Hz)...`);

  const frames = [];
  for (let i = 0; i < TOTAL_FRAMES; i++) {
    const targetMs = captureStartMs + i * TICK_MS;
    const wait = targetMs - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    const booksObj = {};
    for (const inst of INSTRUMENTS) {
      booksObj[inst] = books[inst].snapshot(DEPTH);
    }
    frames.push({ t: i * TICK_MS, books: booksObj });
  }

  for (const ws of sockets) {
    try { ws.close(); } catch {}
  }

  const trades = {};
  for (const inst of INSTRUMENTS) {
    trades[inst] = books[inst].trades.map((tr) => [
      Math.max(0, Math.min(DURATION_MS, tr.tsMs - captureStartMs)),
      tr.side === "buy" ? 0 : 1,
      tr.price,
      roundQty(tr.qty),
    ]);
    console.log(`  ${inst}: updates=${books[inst].updateCount}, trades=${trades[inst].length}`);
  }

  return {
    capturedAt: new Date(captureStartMs).toISOString(),
    durationMs: DURATION_MS,
    tickMs: TICK_MS,
    depth: DEPTH,
    instruments: INSTRUMENTS,
    frames,
    trades,
  };
}

function buildStrategyConfigs() {
  const horizons = [0, 1, 2, 4, 8, 16];
  return STRATEGY_SPECS.map((spec) => {
    const historyPoints = [];
    const histCount = 60;
    const stepMs = 5000;
    const pnlDrift = spec.initial_pnl >= 0 ? spec.initial_pnl * 0.14 : spec.initial_pnl * 0.45;
    let runHwm = spec.initial_pnl - pnlDrift;
    for (let k = 0; k < histCount; k++) {
      const frac = k / (histCount - 1);
      const tOffsetMs = -(histCount - 1 - k) * stepMs;
      const noise = Math.sin(k * 0.45 + spec.alpha_phase) * Math.abs(pnlDrift) * 0.18
        + Math.cos(k * 1.1 + spec.prod_strategy_id) * Math.abs(pnlDrift) * 0.08;
      const p = roundNum(
        k === histCount - 1 ? spec.initial_pnl : spec.initial_pnl - pnlDrift * (1 - frac) + noise,
        2
      );
      if (p > runHwm) runHwm = p;
      const dd = roundNum(Math.max(0, runHwm - p), 2);
      const mos = spec.markout_base.map((base, idx) => {
        const startVal = base * 0.82;
        return roundNum(startVal + (base - startVal) * frac + noise * 0.02 * (idx + 1), 2);
      });
      historyPoints.push([tOffsetMs, p, dd, mos]);
    }
    return {
      ...spec,
      session_id: `demo-${spec.prod_strategy_id}`,
      horizons,
      history: historyPoints,
    };
  });
}

const DEMO_BANNER_CSS = `
.demo-banner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  padding: 8px 16px;
  background: var(--surface-subtle, #1a1a28);
  border-bottom: 1px solid var(--border-default, #2d2d44);
  font-size: 12.5px;
  line-height: 1.4;
  color: var(--text-primary, #f0f0f8);
}
.demo-banner-main {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  min-width: 0;
}
.demo-banner-badge {
  display: inline-flex;
  align-items: center;
  padding: 2px 7px;
  border-radius: 3px;
  background: #6345ff;
  color: #ffffff;
  font-family: "Roboto Mono", ui-monospace, monospace;
  font-weight: 600;
  font-size: 10.5px;
  letter-spacing: 0.08em;
}
.demo-banner-controls {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  flex: 0 0 auto;
  white-space: nowrap;
}
.demo-play-btn {
  height: 26px;
  padding: 0 10px;
  border-radius: 4px;
  border: 1px solid var(--border-default, #3a3a55);
  background: var(--surface-elevated, #232336);
  color: var(--text-primary, #f0f0f8);
  font-family: "Roboto Mono", ui-monospace, monospace;
  font-size: 11px;
  cursor: pointer;
}
.demo-play-btn:hover {
  border-color: #6345ff;
}
.demo-clock {
  font-family: "Roboto Mono", ui-monospace, monospace;
  font-size: 11.5px;
  color: var(--text-secondary, #a2a2be);
  min-width: 92px;
  text-align: right;
}
.demo-banner a {
  color: #8f7bff;
  text-decoration: none;
  font-weight: 500;
}
.demo-banner a:hover {
  text-decoration: underline;
}
[data-theme="light"] .demo-banner a {
  color: #5538ee;
}
@media (max-width: 960px) {
  .demo-banner {
    flex-direction: column;
    align-items: flex-start;
  }
}
`;

const DEMO_BANNER_HTML = `<div class="demo-banner" role="region" aria-label="Demo controls">
  <div class="demo-banner-main">
    <span class="demo-banner-badge">DEMO</span>
    <span>LiveViewer is for controlling strategies and viewing live market ladders/price charts. Try toggling between Ladders / Price / Both views, or checking the ladder, chart or log buttons on a strategy. This demo runs a 15 second loop of data.</span>
  </div>
  <div class="demo-banner-controls">
    <span class="demo-clock" id="demo-clock">00.0s / 15.0s</span>
    <button type="button" class="demo-play-btn" id="demo-play-btn" aria-pressed="false">Pause</button>
    <a href="/core-workflow/live-viewer/">LiveViewer Docs</a>
    <a href="/">&larr; Docs</a>
  </div>
</div>
`;

const DEMO_SHIM_JS = `
(function installLiveViewerDemoShim() {
  const DEFAULT_MARKETS = ${JSON.stringify(INSTRUMENTS)};
  const TRADE_FADE_MS = 3000;
  const LOG_LIMIT = 500;

  // Start with all 6 ladders open unless the URL already specifies markets.
  const initUrl = new URL(window.location.href);
  if (!initUrl.searchParams.has("markets") && !initUrl.searchParams.has("market")) {
    initUrl.searchParams.set("markets", DEFAULT_MARKETS.join(","));
    window.history.replaceState(null, "", initUrl);
  }

  let demoData = null;
  let demoLoadPromise = null;
  let stepInLoop = 0;
  let totalTicks = 0;
  let playing = true;
  let timer = null;
  let demoStartEpochMs = Date.now();
  const clients = new Set();

  // Per-instrument continuous stitched playback state (eliminates vertical cliffs on loop wrap).
  const instPlay = new Map();
  // Live mutable strategy states driven on each tick + interactive /strategy-control.
  const liveStrategies = [];
  const strategyById = new Map();

  const nativeFetch = window.fetch.bind(window);

  function roundNum(value, decimals) {
    const factor = Math.pow(10, decimals);
    return Math.round(value * factor) / factor;
  }

  function roundQty(q) {
    return Number(Number(q).toPrecision(8));
  }

  function tickDecimals(tick) {
    return Math.max(0, Math.round(-Math.log10(tick)));
  }

  function roundToTick(price, tick) {
    return roundNum(Math.round(price / tick) * tick, tickDecimals(tick));
  }

  function rawBookMid(fb) {
    if (!fb || !fb.b.length || !fb.a.length) return 0;
    return (fb.b[0][0] + fb.a[0][0]) / 2;
  }

  function bookMicroprice(bids, asks) {
    if (!bids.length || !asks.length) return null;
    const bp = bids[0].price, bq = bids[0].quantity;
    const ap = asks[0].price, aq = asks[0].quantity;
    if (bq + aq <= 0) return (bp + ap) / 2;
    return (bp * aq + ap * bq) / (bq + aq);
  }

  function initPlaybackAndStrategies(data) {
    demoStartEpochMs = Date.now();
    const totalFrames = data.frames.length;
    const tickByInst = new Map();
    for (const cfg of data.strategyConfigs) tickByInst.set(cfg.instrument, cfg.tick_size);

    data.instruments.forEach((inst, idx) => {
      const tick = tickByInst.get(inst) || 0.01;
      const origMid = rawBookMid(data.frames[0].books[inst]);
      instPlay.set(inst, {
        inst,
        idx,
        tick,
        decimals: tickDecimals(tick),
        origMid,
        dir: 1, // +1 forward (0..N-1), -1 reverse (N-1..0)
        rawFrame: 0,
        offset: 0,
        segmentCount: 0,
        seq: data.frames[0].books[inst].s,
        recentTrades: [], // { tsMs, side, price, qty }
      });
    });

    const nowMs = demoStartEpochMs;
    liveStrategies.length = 0;
    strategyById.clear();

    for (const cfg of data.strategyConfigs) {
      const stBook = getStitchedBook(cfg.instrument, nowMs);
      const startMark = bookMicroprice(stBook.bids, stBook.asks) || rawBookMid(data.frames[0].books[cfg.instrument]);
      const decimals = tickDecimals(cfg.tick_size);

      const s = {
        cfg,
        strategy_id: cfg.strategy_id,
        prod_strategy_id: cfg.prod_strategy_id,
        session_id: cfg.session_id,
        instrument: cfg.instrument,
        mode: cfg.mode,
        pos: cfg.initial_pos,
        starting_position: cfg.initial_pos,
        startMark,
        realizedDelta: 0,
        totalFees: 0,
        pnl: cfg.initial_pnl,
        hwm: cfg.high_water_mark,
        drawdown: roundNum(Math.max(0, cfg.high_water_mark - cfg.initial_pnl), 2),
        drawdown_reduce: cfg.drawdown_reduce,
        drawdown_shutdown: cfg.drawdown_shutdown,
        fills: cfg.initial_fills,
        submits: cfg.initial_submits,
        cancels: cfg.initial_cancels,
        rejects: cfg.initial_rejects,
        cancel_rejects: cfg.initial_cancel_rejects,
        volume: cfg.initial_volume,
        fairValue: startMark,
        sequence: 1000,
        orderCounter: 1,
        fillCountSinceStart: 0,
        bidOrder: null,
        askOrder: null,
        recentFills: [],
        pendingMarkoutFills: [],
        markoutQuote: cfg.markout_base.slice(),
        markoutFee: cfg.horizons.map(() => 0),
        logId: 1,
        logs: [],
        history: cfg.history.map(([offsetMs, pnl, drawdown, markouts]) => ({
          timestamp_ns: (nowMs + offsetMs) * 1e6,
          pnl,
          drawdown,
          markouts: markouts.slice(),
        })),
        lastHistoryMs: nowMs,
      };

      pushLog(s, nowMs - 12000, "info", "Session started for " + s.strategy_id + " on " + s.instrument + " (mode=" + s.mode + ")", false);
      pushLog(s, nowMs - 6400, "info", "Resting quotes around microprice " + roundNum(startMark, decimals), false);
      pushLog(s, nowMs - 2100, "info", "Position synced: " + s.pos + " " + s.instrument.split(".")[1] + " · PnL " + (s.pnl >= 0 ? "+" : "") + s.pnl.toFixed(2), false);

      updateStrategyQuotes(s, stBook, nowMs, false);
      liveStrategies.push(s);
      strategyById.set(s.strategy_id, s);
    }
  }

  function pushLog(s, tsMs, level, text, broadcast) {
    const line = {
      id: s.logId++,
      level,
      timestamp_ns: tsMs * 1e6,
      text,
    };
    s.logs.push(line);
    if (s.logs.length > LOG_LIMIT) s.logs.shift();
    if (broadcast) {
      const payload = JSON.stringify({ strategy_id: s.strategy_id, lines: [line] });
      for (const client of clients) client.emit("strategy_log", payload);
    }
  }

  function advanceInstrument(ps, nowMs) {
    const totalFrames = demoData.frames.length;
    const prevRaw = ps.rawFrame;
    const prevMid = rawBookMid(demoData.frames[prevRaw].books[ps.inst]) + ps.offset;

    let nextRaw = prevRaw + ps.dir;
    if (nextRaw >= totalFrames || nextRaw < 0) {
      ps.segmentCount += 1;
      // Pick next direction to keep price bounded near origMid without uniform mirror symmetry.
      const driftRatio = ps.origMid > 0 ? (prevMid - ps.origMid) / ps.origMid : 0;
      const forwardDelta = rawBookMid(demoData.frames[totalFrames - 1].books[ps.inst]) - rawBookMid(demoData.frames[0].books[ps.inst]);
      let nextDir;
      if (Math.abs(driftRatio) > 0.002 && forwardDelta !== 0) {
        // Choose whichever direction moves back toward origMid.
        nextDir = (driftRatio > 0) === (forwardDelta > 0) ? -1 : 1;
      } else {
        // Deterministic varied sequence per instrument so charts don't look uniformly periodic.
        const pattern = [1, -1, 1, 1, -1, -1, 1, -1];
        nextDir = pattern[(ps.segmentCount + ps.idx * 2) % pattern.length];
      }
      ps.dir = nextDir;
      nextRaw = nextDir === 1 ? 0 : totalFrames - 1;
      const nextRawMid = rawBookMid(demoData.frames[nextRaw].books[ps.inst]);
      ps.offset = roundToTick(prevMid - nextRawMid, ps.tick);
      // Safety floor so prices stay positive.
      if (nextRawMid + ps.offset <= ps.tick * 20) {
        ps.offset = 0;
      }
    }

    ps.rawFrame = nextRaw;
    ps.seq += 1;

    // Collect real trades that occurred in this 200ms frame slice, shifted by ps.offset.
    const t0 = nextRaw * demoData.tickMs;
    const t1 = t0 + demoData.tickMs;
    const rawTrades = demoData.trades[ps.inst] || [];
    for (let i = 0; i < rawTrades.length; i++) {
      const tr = rawTrades[i];
      if (tr[0] >= t0 && tr[0] < t1) {
        const shiftedPx = roundNum(tr[2] + ps.offset, ps.decimals);
        if (shiftedPx > 0) {
          ps.recentTrades.push({
            tsMs: nowMs,
            side: tr[1] === 0 ? "buy" : "sell",
            price: shiftedPx,
            qty: tr[3],
          });
        }
      }
    }
    while (ps.recentTrades.length > 0 && nowMs - ps.recentTrades[0].tsMs >= TRADE_FADE_MS) {
      ps.recentTrades.shift();
    }
  }

  function getStitchedBook(inst, nowMs) {
    const ps = instPlay.get(inst);
    const fb = demoData.frames[ps.rawFrame].books[inst];
    const bids = fb.b.map(([p, q]) => ({ price: roundNum(p + ps.offset, ps.decimals), quantity: q }));
    const asks = fb.a.map(([p, q]) => ({ price: roundNum(p + ps.offset, ps.decimals), quantity: q }));
    const bestBid = bids[0] || null;
    const bestAsk = asks[0] || null;
    const mid = bestBid && bestAsk ? (bestBid.price + bestAsk.price) / 2 : null;
    const spreadBps = bestBid && bestAsk && mid > 0 ? ((bestAsk.price - bestBid.price) / mid) * 10000 : null;

    const byPrice = new Map();
    let spread = null;
    for (let i = 0; i < ps.recentTrades.length; i++) {
      const tr = ps.recentTrades[i];
      if (nowMs - tr.tsMs >= TRADE_FADE_MS) continue;
      const prev = byPrice.get(tr.price);
      if (!prev || prev.side !== tr.side) {
        byPrice.set(tr.price, { side: tr.side, price: tr.price, quantity: tr.qty, count: 1, last_trade_unix_ms: tr.tsMs });
      } else {
        prev.quantity = roundQty(prev.quantity + tr.qty);
        prev.count += 1;
        if (tr.tsMs > prev.last_trade_unix_ms) prev.last_trade_unix_ms = tr.tsMs;
      }
      if (bestBid && bestAsk && tr.price > bestBid.price && tr.price < bestAsk.price) {
        if (!spread || spread.side !== tr.side) {
          spread = { side: tr.side, quantity: tr.qty, count: 1, last_trade_unix_ms: tr.tsMs };
        } else {
          spread.quantity = roundQty(spread.quantity + tr.qty);
          spread.count += 1;
          if (tr.tsMs > spread.last_trade_unix_ms) spread.last_trade_unix_ms = tr.tsMs;
        }
      }
    }

    return {
      instrument: inst,
      valid: true,
      bids,
      asks,
      best_bid: bestBid,
      best_ask: bestAsk,
      mid,
      spread_bps: spreadBps,
      last_update_ns: nowMs * 1e6,
      publisher_sequence: ps.seq,
      trades: Array.from(byPrice.values()),
      spread_trades: spread,
    };
  }

  function makeOrder(s, side, price, qty, nowMs) {
    const id = s.strategy_id + "-" + (side === "buy" ? "b" : "a") + "-" + (s.orderCounter++);
    return {
      internal_order_id: id,
      venue_order_id: id,
      actor_id: s.strategy_id + "_quoter",
      instrument: s.instrument,
      side,
      order_type: "limit",
      time_in_force: "gtc",
      price,
      quantity: qty,
      remaining_quantity: qty,
      filled_quantity: 0,
      fee_quote: 0,
      status: "resting",
      created_timestamp: nowMs * 1e6,
      updated_timestamp: nowMs * 1e6,
    };
  }

  function updateStrategyQuotes(s, book, nowMs, countActions) {
    const tick = s.cfg.tick_size;
    const bestBid = book.best_bid ? book.best_bid.price : s.fairValue - tick;
    const bestAsk = book.best_ask ? book.best_ask.price : s.fairValue + tick;
    const flatEps = s.cfg.fill_size * 0.05;

    if (s.mode === "Stopped") {
      if (s.bidOrder) {
        if (countActions) s.cancels += 1;
        s.bidOrder = null;
      }
      if (s.askOrder) {
        if (countActions) s.cancels += 1;
        s.askOrder = null;
      }
      return;
    }

    let wantBid = true;
    let wantAsk = true;
    let bidQty = s.cfg.quote_size;
    let askQty = s.cfg.quote_size;

    if (s.mode === "ReducePosition") {
      if (Math.abs(s.pos) < flatEps) {
        s.pos = 0;
        s.mode = "Stopped";
        if (s.bidOrder) {
          if (countActions) s.cancels += 1;
          s.bidOrder = null;
        }
        if (s.askOrder) {
          if (countActions) s.cancels += 1;
          s.askOrder = null;
        }
        if (countActions) {
          pushLog(s, nowMs, "info", "ReducePosition reached flat -> Stopped", true);
        }
        return;
      } else if (s.pos > 0) {
        wantBid = false;
        askQty = roundQty(Math.min(s.cfg.quote_size, s.pos));
      } else {
        wantAsk = false;
        bidQty = roundQty(Math.min(s.cfg.quote_size, -s.pos));
      }
    }

    const desiredBid = roundToTick(Math.min(bestBid, s.fairValue - tick), tick);
    const desiredAsk = roundToTick(Math.max(bestAsk, s.fairValue + tick), tick);

    if (!wantBid) {
      if (s.bidOrder) {
        if (countActions) s.cancels += 1;
        s.bidOrder = null;
      }
    } else if (!s.bidOrder || s.bidOrder.price !== desiredBid || s.bidOrder.quantity !== bidQty) {
      if (s.bidOrder && countActions) s.cancels += 1;
      if (countActions) s.submits += 1;
      s.bidOrder = makeOrder(s, "buy", desiredBid, bidQty, nowMs);
    }

    if (!wantAsk) {
      if (s.askOrder) {
        if (countActions) s.cancels += 1;
        s.askOrder = null;
      }
    } else if (!s.askOrder || s.askOrder.price !== desiredAsk || s.askOrder.quantity !== askQty) {
      if (s.askOrder && countActions) s.cancels += 1;
      if (countActions) s.submits += 1;
      s.askOrder = makeOrder(s, "sell", desiredAsk, askQty, nowMs);
    }
  }

  function stepStrategy(s, book, nowMs) {
    const cfg = s.cfg;
    const mark = bookMicroprice(book.bids, book.asks);
    if (mark == null) return;
    const decimals = tickDecimals(cfg.tick_size);

    const wave = Math.sin((totalTicks / 75) * Math.PI * 2 * 1.5 + cfg.alpha_phase)
      + 0.45 * Math.cos((totalTicks / 75) * Math.PI * 2 * 3 + cfg.alpha_phase * 0.7);
    s.fairValue = roundNum(mark * (1 + (wave * cfg.alpha_bps) / 10000), decimals + 2);

    updateStrategyQuotes(s, book, nowMs, true);

    // Trigger realistic fills only on currently active resting orders.
    const shouldFill = s.mode !== "Stopped"
      && totalTicks > 0
      && ((totalTicks + cfg.fill_offset_ticks) % cfg.fill_interval_ticks === 0);

    if (shouldFill) {
      const candidates = [];
      if (s.bidOrder) candidates.push(s.bidOrder);
      if (s.askOrder) candidates.push(s.askOrder);
      if (candidates.length > 0) {
        const chosen = candidates.length === 1
          ? candidates[0]
          : candidates[s.fillCountSinceStart % 2];
        const jitter = 0.75 + ((s.fillCountSinceStart * 37 + cfg.prod_strategy_id * 13) % 50) / 100;
        let fillQty = roundQty(Math.min(chosen.remaining_quantity, cfg.fill_size * jitter));
        if (s.mode === "ReducePosition") {
          fillQty = roundQty(Math.min(fillQty, Math.abs(s.pos)));
        }
        if (fillQty > 0) {
          const side = chosen.side;
          const fillPrice = chosen.price;
          const signedQty = side === "buy" ? fillQty : -fillQty;
          const notional = fillPrice * fillQty;
          const fee = (notional * cfg.fee_bps) / 10000;

          s.realizedDelta += signedQty * (s.startMark - fillPrice);
          s.totalFees += fee;
          s.pos = roundQty(s.pos + signedQty);
          if (Math.abs(s.pos) < cfg.fill_size * 0.01) s.pos = 0;
          s.fills += 1;
          s.volume = roundNum(s.volume + notional, 2);
          s.submits += 1;
          s.fillCountSinceStart += 1;

          const fillId = s.strategy_id + "-f-" + (s.orderCounter++);
          s.recentFills.push({
            internal_order_id: fillId,
            venue_order_id: fillId,
            actor_id: s.strategy_id + "_quoter",
            instrument: s.instrument,
            side,
            order_type: "limit",
            time_in_force: "gtc",
            price: fillPrice,
            quantity: fillQty,
            remaining_quantity: 0,
            filled_quantity: fillQty,
            fee_quote: roundNum(fee, 4),
            status: "filled",
            created_timestamp: (nowMs - 500) * 1e6,
            updated_timestamp: nowMs * 1e6,
            tsMs: nowMs,
          });
          s.pendingMarkoutFills.push({
            tsMs: nowMs,
            signedQty,
            price: fillPrice,
            fee,
            scored: cfg.horizons.map(() => false),
          });
          pushLog(s, nowMs, "info", "FILL " + side.toUpperCase() + " " + fillQty + " " + s.instrument + " @ " + fillPrice + " (pos=" + s.pos + ")", true);
          // Refresh quotes immediately if ReducePosition just flattened.
          if (s.mode === "ReducePosition") updateStrategyQuotes(s, book, nowMs, true);
        }
      }
    }

    // Score markouts against current Microprice as fills age past each horizon.
    for (let i = s.pendingMarkoutFills.length - 1; i >= 0; i--) {
      const f = s.pendingMarkoutFills[i];
      let allScored = true;
      for (let hIdx = 0; hIdx < cfg.horizons.length; hIdx++) {
        if (!f.scored[hIdx]) {
          if (nowMs - f.tsMs >= cfg.horizons[hIdx] * 1000) {
            s.markoutQuote[hIdx] = roundNum(s.markoutQuote[hIdx] + f.signedQty * (mark - f.price), 2);
            s.markoutFee[hIdx] = roundNum(s.markoutFee[hIdx] + f.fee, 2);
            f.scored[hIdx] = true;
          } else {
            allScored = false;
          }
        }
      }
      if (allScored) s.pendingMarkoutFills.splice(i, 1);
    }

    // Prune recent fills older than 3000ms.
    while (s.recentFills.length > 0 && nowMs - s.recentFills[0].tsMs >= 3000) {
      s.recentFills.shift();
    }

    // Mark-to-market PnL and drawdown.
    s.pnl = roundNum(cfg.initial_pnl + s.realizedDelta + s.pos * (mark - s.startMark) - s.totalFees, 2);
    if (s.pnl > s.hwm) s.hwm = s.pnl;
    s.drawdown = roundNum(Math.max(0, s.hwm - s.pnl), 2);

    // Automatic drawdown protection (mirrors live strategy risk behavior).
    if (s.mode !== "Stopped" && s.drawdown >= s.drawdown_shutdown) {
      s.mode = "Stopped";
      updateStrategyQuotes(s, book, nowMs, true);
      pushLog(s, nowMs, "warn", "Drawdown " + s.drawdown.toFixed(2) + " hit shutdown limit " + s.drawdown_shutdown + " -> Stopped", true);
    } else if (s.mode === "Normal" && s.drawdown >= s.drawdown_reduce) {
      s.mode = "ReducePosition";
      updateStrategyQuotes(s, book, nowMs, true);
      pushLog(s, nowMs, "warn", "Drawdown " + s.drawdown.toFixed(2) + " hit reduce limit " + s.drawdown_reduce + " -> ReducePosition", true);
    }

    s.sequence += 1;

    if (nowMs - s.lastHistoryMs >= 5000) {
      s.lastHistoryMs = nowMs;
      s.history.push({
        timestamp_ns: nowMs * 1e6,
        pnl: s.pnl,
        drawdown: s.drawdown,
        markouts: s.cfg.horizons.map((_, idx) => roundNum(s.markoutQuote[idx] - s.markoutFee[idx], 2)),
      });
      if (s.history.length > 5000) s.history.shift();
    }
  }

  function buildStrategyStatus(s, nowMs) {
    const activeOrders = [];
    if (s.bidOrder) activeOrders.push(s.bidOrder);
    if (s.askOrder) activeOrders.push(s.askOrder);

    return {
      schema_version: 1,
      message_type: "strategy_status",
      strategy_id: s.strategy_id,
      prod_strategy_id: s.prod_strategy_id,
      session_id: s.session_id,
      status_subject: "demo.status." + s.prod_strategy_id,
      control_subject: "demo.control." + s.prod_strategy_id,
      timestamp_ns: nowMs * 1e6,
      sequence: s.sequence,
      received_unix_ms: nowMs,
      wallet: null,
      wallets: [],
      mode: s.mode,
      positions: [{ instrument: s.instrument, position: s.pos, starting_position: s.starting_position }],
      pnl: s.pnl,
      high_water_mark: s.hwm,
      drawdown: s.drawdown,
      drawdown_reduce: s.drawdown_reduce,
      drawdown_shutdown: s.drawdown_shutdown,
      pnl_mark_valid: true,
      fair_value: s.fairValue,
      submit_actions_sent: s.submits,
      cancel_actions_sent: s.cancels,
      fills: s.fills,
      rejects: s.rejects,
      cancel_rejects: s.cancel_rejects,
      fill_volume_quote: s.volume,
      gas_spent_mon: null,
      markouts: s.cfg.horizons.map((h, idx) => ({
        horizon_seconds: h,
        markout_quote: s.markoutQuote[idx],
        fee_quote: s.markoutFee[idx],
      })),
      feeds_valid: true,
      feeds: [{ instrument: s.instrument, valid: true, stale: false, crossed: false, gapped: false }],
      actors: [{
        actor_id: s.strategy_id + "_quoter",
        actor_type: "Quoter",
        instrument: s.instrument,
        valuation: "Microprice",
        fair_value: s.fairValue,
        fair_value_number: s.fairValue,
        fair_value_is_valid: true,
      }],
      active_orders: activeOrders,
      recently_filled_orders: s.recentFills.map(({ tsMs, ...order }) => order),
    };
  }

  function buildSnapshot(requestedSet, includeAvailable) {
    const nowMs = Date.now();
    const nowNs = nowMs * 1e6;
    const books = [];
    const feeds = [];

    for (const inst of demoData.instruments) {
      if (!requestedSet.has(inst)) continue;
      const book = getStitchedBook(inst, nowMs);
      feeds.push({
        feed_id: inst,
        instrument: inst,
        exchange: inst.split(".")[0],
        channel: "default",
        publisher_sequence: book.publisher_sequence,
        publisher_session_id: "demo",
        event_ts_ns: nowNs,
        received_ts_ns: nowNs,
        normalized_ts_ns: nowNs,
        published_ts_ns: nowNs,
      });
      books.push(book);
    }

    const snap = {
      sequence: totalTicks + 1,
      now_unix_ms: nowMs,
      book_depth: demoData.depth,
      status: {
        connection: "connected",
        message: playing ? "demo replay (15s loop)" : "demo replay (paused)",
        nats_url: "demo://static-replay",
        subjects: ["md.*.*.*"],
        updated_unix_ms: nowMs,
      },
      feeds,
      books,
      strategies: liveStrategies.map((s) => buildStrategyStatus(s, nowMs)),
    };
    if (includeAvailable) snap.available_instruments = demoData.instruments.slice();
    return snap;
  }

  function updateClockUi() {
    const el = document.getElementById("demo-clock");
    if (!el || !demoData) return;
    const curSec = (stepInLoop * demoData.tickMs) / 1000;
    const totalSec = demoData.durationMs / 1000;
    el.textContent = curSec.toFixed(1).padStart(4, "0") + "s / " + totalSec.toFixed(1) + "s";
  }

  function tick() {
    if (!demoData || !playing) return;
    const nowMs = Date.now();
    totalTicks += 1;
    stepInLoop = (stepInLoop + 1) % demoData.frames.length;

    const currentBooks = new Map();
    for (const inst of demoData.instruments) {
      const ps = instPlay.get(inst);
      advanceInstrument(ps, nowMs);
      currentBooks.set(inst, getStitchedBook(inst, nowMs));
    }

    for (const s of liveStrategies) {
      stepStrategy(s, currentBooks.get(s.instrument), nowMs);
    }

    updateClockUi();
    for (const client of clients) client.sendUpdate();
  }

  function startLoop() {
    if (timer) return;
    updateClockUi();
    timer = setInterval(tick, demoData.tickMs);
  }

  function loadDemoData() {
    if (!demoLoadPromise) {
      demoLoadPromise = nativeFetch("./data.json")
        .then((res) => {
          if (!res.ok) throw new Error("Failed to load demo data: HTTP " + res.status);
          return res.json();
        })
        .then((data) => {
          demoData = data;
          initPlaybackAndStrategies(data);
          startLoop();
          for (const client of clients) client.sendInitial();
          return data;
        });
    }
    return demoLoadPromise;
  }

  class DemoEventSource {
    constructor(url) {
      this.url = url;
      this.listeners = new Map();
      this.closed = false;
      const parsed = new URL(url, window.location.origin);
      const raw = parsed.searchParams.get("instruments") || "";
      this.requested = new Set(
        raw.split(",").map((s) => s.trim().toUpperCase()).filter(Boolean)
      );
      clients.add(this);
      loadDemoData().then(() => {
        if (!this.closed) this.sendInitial();
      }).catch((err) => {
        console.error(err);
        if (typeof this.onerror === "function") this.onerror(err);
      });
    }

    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    }

    emit(type, data) {
      if (this.closed) return;
      const list = this.listeners.get(type) || [];
      const event = { type, data };
      for (const fn of list) fn(event);
    }

    sendInitial() {
      if (this.closed || !demoData) return;
      this.emit("open", "");
      this.emit("snapshot", JSON.stringify(buildSnapshot(this.requested, true)));
    }

    sendUpdate() {
      if (this.closed || !demoData) return;
      this.emit("books", JSON.stringify(buildSnapshot(this.requested, false)));
    }

    close() {
      this.closed = true;
      clients.delete(this);
    }
  }

  window.EventSource = function (url, opts) {
    if (String(url).startsWith("/events")) return new DemoEventSource(url);
    return new EventSource(url, opts);
  };

  window.fetch = async function (input, init) {
    const urlStr = typeof input === "string" ? input : input?.url || "";
    if (urlStr.startsWith("/strategy-log")) {
      await loadDemoData();
      const parsed = new URL(urlStr, window.location.origin);
      const strategyId = parsed.searchParams.get("strategy_id");
      const s = strategyById.get(strategyId);
      return new Response(JSON.stringify({ strategy_id: strategyId, lines: s ? s.logs : [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }
    if (urlStr.startsWith("/strategy-history")) {
      await loadDemoData();
      const parsed = new URL(urlStr, window.location.origin);
      const strategyId = parsed.searchParams.get("strategy_id");
      const s = strategyById.get(strategyId);
      const body = s
        ? {
            strategy_id: s.strategy_id,
            session_id: s.session_id,
            sample_interval_ms: 5000,
            capacity: 5000,
            horizons_seconds: s.cfg.horizons,
            points: s.history,
          }
        : {
            strategy_id: strategyId || "",
            session_id: "",
            sample_interval_ms: 5000,
            capacity: 5000,
            horizons_seconds: [0, 1, 2, 4, 8, 16],
            points: [],
          };
      return new Response(JSON.stringify(body), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }
    if (urlStr.startsWith("/strategy-control")) {
      await loadDemoData();
      const req = init?.body ? JSON.parse(init.body) : {};
      const s = strategyById.get(req.strategy_id);
      if (!s) {
        return new Response(JSON.stringify({ accepted: false, message: "Unknown strategy" }), {
          status: 404,
          headers: { "Content-Type": "application/json" },
        });
      }
      const nowMs = Date.now();
      const book = getStitchedBook(s.instrument, nowMs);
      if (req.command === "set_mode" && ["Normal", "ReducePosition", "Stopped"].includes(req.mode)) {
        const prevMode = s.mode;
        s.mode = req.mode;
        const openBefore = (s.bidOrder ? 1 : 0) + (s.askOrder ? 1 : 0);
        updateStrategyQuotes(s, book, nowMs, true);
        const note = s.mode === "Stopped" && openBefore > 0
          ? " (canceled " + openBefore + " resting order" + (openBefore === 1 ? "" : "s") + ")"
          : "";
        pushLog(s, nowMs, "info", "Control: mode " + prevMode + " -> " + s.mode + note, true);
      } else if (req.command === "set_drawdown_params") {
        const reduce = Number(req.drawdown_reduce);
        const shutdown = Number(req.drawdown_shutdown);
        if (!Number.isFinite(reduce) || !Number.isFinite(shutdown) || reduce <= 0 || shutdown < reduce) {
          return new Response(JSON.stringify({ accepted: false, message: "Invalid drawdown limits" }), {
            status: 400,
            headers: { "Content-Type": "application/json" },
          });
        }
        s.drawdown_reduce = reduce;
        s.drawdown_shutdown = shutdown;
        pushLog(s, nowMs, "info", "Control: drawdown limits set to reduce=" + reduce + ", shutdown=" + shutdown, true);
      } else if (req.command === "reset_high_water_mark") {
        s.hwm = s.pnl;
        s.drawdown = 0;
        pushLog(s, nowMs, "info", "Control: high-water mark reset to " + s.hwm.toFixed(2), true);
      } else {
        return new Response(JSON.stringify({ accepted: false, message: "Unsupported control command" }), {
          status: 400,
          headers: { "Content-Type": "application/json" },
        });
      }
      s.sequence += 1;
      const status = buildStrategyStatus(s, nowMs);
      for (const client of clients) client.sendUpdate();
      return new Response(JSON.stringify({ accepted: true, message: "applied", status }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }
    return nativeFetch(input, init);
  };

  window.addEventListener("DOMContentLoaded", () => {
    const playBtn = document.getElementById("demo-play-btn");
    if (playBtn) {
      playBtn.addEventListener("click", () => {
        playing = !playing;
        playBtn.textContent = playing ? "Pause" : "Play";
        playBtn.setAttribute("aria-pressed", playing ? "false" : "true");
        for (const client of clients) client.sendUpdate();
      });
    }
  });
})();
`;

function buildHtml() {
  const fontsCss = fs.readFileSync(path.join(UI_DIR, "fonts.css"), "utf8");
  const viewerCss = fs.readFileSync(path.join(UI_DIR, "viewer.css"), "utf8");
  // Keep .read-only-tag hidden so interactive strategy controls are enabled.
  const bodyHtml = fs
    .readFileSync(path.join(UI_DIR, "body.html"), "utf8")
    .replace("<body>\n", `<body>\n${DEMO_BANNER_HTML}`);

  const strategyChartJs = fs.readFileSync(path.join(UI_DIR, "strategy_chart.js"), "utf8");
  const strategyFiltersJs = fs.readFileSync(path.join(UI_DIR, "strategy_filters.js"), "utf8");
  const ladderMotionJs = fs.readFileSync(path.join(UI_DIR, "ladder_motion.js"), "utf8");
  const orderLogJs = fs.readFileSync(path.join(UI_DIR, "order_log.js"), "utf8");
  const viewerJs = fs.readFileSync(path.join(UI_DIR, "viewer.js"), "utf8");

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>monte — LiveViewer Demo</title>
<link rel="icon" type="image/png" sizes="32x32" href="data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAABE0lEQVR4AexUsQqCUBS9CjVUEP1AQy0tNbSUEE19QHu/V3N9QGN/0OLiFoQgRKtS9o4pPF/P1EF0uOLRe73n3Xs44DX3x1dYJ0yq+WIB7AA70GwHRkOi3dbMBOryGlnOjRR3vTDksjbOdADNrXlmOWqGOnhIlmL4eJge2G6h8h/aCd0OkSUNd72QVPhBGHUGb7MyqCfOqBz0mU4MArLEaAWgWdRdPGwnpPPlF7YjivHteqTl3O5EMyEAGPRjsvLSCpA5fiBn5eIiZ3MFlBtZns0C2AF2oJkOFFkgQbyK8efLMfIy0DrweBIdTu8IV/u789WmWMUJB7FaR46zCQfrGt9UaAWopCpzFsAOsAOVO5D3C38AAAD//7CYR9cAAAAGSURBVAMAZiTbIbnOIQcAAAAASUVORK5CYII=">
<script>
try {
  const theme = localStorage.getItem("live-viewer-theme") ?? localStorage.getItem("market-data-viewer-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
} catch (_) { /* Storage can be unavailable in private browser contexts. */ }
</script>
<style>
${fontsCss}
${viewerCss}
${DEMO_BANNER_CSS}
</style>
</head>
${bodyHtml}
<script>
${DEMO_SHIM_JS}

${strategyChartJs}

${strategyFiltersJs}

${ladderMotionJs}

${orderLogJs}

${viewerJs}
</script>
</body>
</html>
`;
}

async function main() {
  const args = new Set(process.argv.slice(2));
  const doCapture = args.has("--capture");
  const doResim = args.has("--resim");

  fs.mkdirSync(OUT_DIR, { recursive: true });
  const dataPath = path.join(OUT_DIR, "data.json");
  const htmlPath = path.join(OUT_DIR, "index.html");

  if (doCapture || !fs.existsSync(dataPath)) {
    const marketData = await captureMarketData();
    const strategyConfigs = buildStrategyConfigs();
    const payload = { ...marketData, strategyConfigs };
    fs.writeFileSync(dataPath, JSON.stringify(payload) + "\n", "utf8");
    console.log(`Wrote ${dataPath} (${(fs.statSync(dataPath).size / 1024).toFixed(1)} KiB)`);
  } else if (doResim) {
    const existing = JSON.parse(fs.readFileSync(dataPath, "utf8"));
    const { strategies: _oldStrategies, ...marketOnly } = existing;
    const strategyConfigs = buildStrategyConfigs();
    const payload = { ...marketOnly, strategyConfigs };
    fs.writeFileSync(dataPath, JSON.stringify(payload) + "\n", "utf8");
    console.log(`Updated strategyConfigs -> ${dataPath} (${(fs.statSync(dataPath).size / 1024).toFixed(1)} KiB)`);
  }

  const html = buildHtml();
  fs.writeFileSync(htmlPath, html, "utf8");
  console.log(`Wrote ${htmlPath} (${(fs.statSync(htmlPath).size / 1024).toFixed(1)} KiB)`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
