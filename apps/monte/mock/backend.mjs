#!/usr/bin/env node
// Mock LiveViewer backend: imitates the Rust `live_viewer` HTTP server
// (crates/live_viewer/src/http.rs) with SYNTHETIC market and strategy data,
// so the real page can be viewed without building Rust. Node built-ins only.
//
//   node apps/monte/mock/backend.mjs        # http://127.0.0.1:8787/
//   PORT=9000 node apps/monte/mock/backend.mjs
//
// The page is assembled from the repo on every request, exactly as
// `index_html_from_source` does (crates/live_viewer/src/ui.rs `PARTS`), and
// runs in read-only mode: POST /strategy-control is refused with 403.
//
//   MOCK_CONTROL_TOKEN=abc node apps/monte/mock/backend.mjs
//
// instead wants that token in X-Control-Token, as a viewer started with a fixed
// control token does: a control without it is refused with 403. With it, the
// strategies answer: modes change, and orders placed by hand from a ladder
// (place_order, cancel_order, cancel_manual_orders) rest, fill and cancel.
//
//   MOCK_EMBED_TOKEN=1 node apps/monte/mock/backend.mjs
//
// does the same with a token of its own (MOCK_CONTROL_TOKEN, or a new one at
// every start), and puts it in its page for a loopback host, as a viewer on a
// loopback address with no fixed token does. The console reads it from there.
//
//   MOCK_INCIDENTS=1 node apps/monte/mock/backend.mjs
//
// also replays an incident on demo-quoter-2 every few minutes: it stops by
// itself, restarts (new session, Stopped), and is set back to Normal by a
// control command, logging each mode change as the bot does.
//
//   MOCK_LOG=fields node apps/monte/mock/backend.mjs
//
// sends each part of an order's log line in a field of its own, and its text
// blank, instead of the text LiveViewer writes for it.

import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";
import { createSimulationJobs } from "./simulationJobs.mjs";
import { simulationDetail, simulationList } from "./simulations.mjs";

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || "127.0.0.1";
/** The control token this mock wants, as a viewer started with LIVE_VIEWER_CONTROL_TOKEN does; empty for read-only. */
const EMBED_TOKEN = process.env.MOCK_EMBED_TOKEN === "1";
const CONTROL_TOKEN = (process.env.MOCK_CONTROL_TOKEN || "").trim() || (EMBED_TOKEN ? crypto.randomBytes(16).toString("hex") : "");
/** Hosts the token is put in the page for: loopback only, as the viewer does. */
const LOOPBACK_HOST = /^(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/;
/** The actor manual orders are placed under, and how many may be open per strategy. */
const MANUAL_ACTOR = "Manual";
const MANUAL_MAX_OPEN = 10;
/** Order lines as fields with a blank text, rather than as text with no price, quantity, message, fill or replaced order. */
const LOG_FIELDS = process.env.MOCK_LOG === "fields";
const NOT_AN_ORDER = ["error", "warn", "info", "note", "new_session", "mode_change", "feed_status"];
const REPO = process.env.REPO || fileURLToPath(new URL("../../..", import.meta.url));
const UI_SRC = path.join(REPO, "crates/live_viewer/src");

const BOOK_DEPTH = 50;
const SSE_UPDATE_INTERVAL_MS = 200;
const SSE_KEEPALIVE_MS = 15000;
// A client that stops reading (a suspended tab, a dead socket) would make
// every write pile up in memory; past this many unsent bytes it is dropped
// and the browser reconnects to a fresh snapshot.
const SSE_MAX_BUFFERED_BYTES = 2 * 1024 * 1024;
const TRADE_FADE_MS = 3000;
const HISTORY_SAMPLE_INTERVAL_NS = 5_000_000_000;
const HISTORY_CAPACITY = 5000;
const LOG_CAPACITY = 2000;
const LADDER_RELEASE_GRACE_MS = 10000;
const MARKOUT_HORIZONS = [0, 1, 2, 4, 8, 16];

// ---------------------------------------------------------------------------
// Page assembly (mirror of ui.rs PARTS)
// ---------------------------------------------------------------------------

const HEAD = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>LiveViewer</title>
<script>
try {
  const theme = localStorage.getItem("live-viewer-theme") ?? localStorage.getItem("market-data-viewer-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
} catch (_) { /* Storage can be unavailable in private browser contexts. */ }
</script>
<style>
`;

const PARTS = [
  { markup: HEAD },
  { file: "ui/fonts.css" },
  { file: "ui/viewer.css" },
  { file: "../../../apps/live-viewer/market-filters.css" },
  { markup: "\n</style>\n</head>\n" },
  { file: "ui/body.html" },
  { markup: "<script>\n" },
  { file: "../../../apps/live-viewer/market-filters.js" },
  { markup: "\n\n" },
  { file: "ui/strategy_chart.js" },
  { markup: "\n\n" },
  { file: "ui/strategy_filters.js" },
  { markup: "\n\n" },
  { file: "ui/ladder_motion.js" },
  { markup: "\n\n" },
  { file: "ui/viewer.js" },
  { markup: "</script>\n</body>\n</html>\n" },
];

function indexHtml() {
  let page = "";
  for (const part of PARTS) {
    page += part.markup ?? fs.readFileSync(path.join(UI_SRC, part.file), "utf8");
  }
  // This mock is read-only (with_read_only_tag), unless it wants a control token.
  if (CONTROL_TOKEN) return page;
  return page.replace('class="read-only-tag" hidden', 'class="read-only-tag"');
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const nowMs = () => Date.now();
const nowNs = () => Date.now() * 1e6 + Math.floor(Math.random() * 1e6);
const rand = (lo, hi) => lo + Math.random() * (hi - lo);
const randInt = (lo, hi) => Math.floor(rand(lo, hi + 1));
const gauss = () => {
  let u = 0, v = 0;
  while (u === 0) u = Math.random();
  while (v === 0) v = Math.random();
  return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
};
const pick = list => list[Math.floor(Math.random() * list.length)];
const round = (value, decimals) => Number(value.toFixed(decimals));
const hex = bytes => crypto.randomBytes(bytes).toString("hex");

// ---------------------------------------------------------------------------
// Markets
// ---------------------------------------------------------------------------

// Two underlying random walks; each instrument tracks one with a small basis.
const underlyings = {
  MON: { price: 0.03412, vol: 0.00025 },
  BTC: { price: 97250, vol: 0.00012 },
  ETH: { price: 3412, vol: 0.00016 },
};

const INSTRUMENTS = [
  { id: "KURU2.MONUSDC", underlying: "MON", basis: 0.00002, tick: 0.000001, halfSpreadTicks: 3, qty: [500, 40000], qtyDecimals: 0 },
  { id: "COINBASE.MONUSD", underlying: "MON", basis: 0, tick: 0.00001, halfSpreadTicks: 1, qty: [200, 25000], qtyDecimals: 0 },
  { id: "HYPERLIQUID.MONUSDCP", underlying: "MON", basis: -0.00001, tick: 0.000001, halfSpreadTicks: 2, qty: [1000, 60000], qtyDecimals: 0 },
  { id: "COINBASE.BTCUSD", underlying: "BTC", basis: 0, tick: 0.01, halfSpreadTicks: 1, qty: [0.001, 0.8], qtyDecimals: 4 },
  { id: "HYPERLIQUID.BTCUSDCP", underlying: "BTC", basis: 4, tick: 1, halfSpreadTicks: 1, qty: [0.001, 2.5], qtyDecimals: 5 },
  { id: "OKX.BTCUSDTP", underlying: "BTC", basis: -3, tick: 0.1, halfSpreadTicks: 1, qty: [0.01, 4], qtyDecimals: 2 },
  { id: "UNIV3.8453.ETHUSDC_500", underlying: "ETH", basis: 0, tick: 0.1, halfSpreadTicks: 4, qty: [0.05, 12], qtyDecimals: 3 },
];

const priceDecimals = tick => Math.max(0, Math.ceil(-Math.log10(tick) - 1e-9));

class Market {
  constructor(spec) {
    Object.assign(this, spec);
    this.exchange = spec.id.split(".")[0];
    this.decimals = priceDecimals(spec.tick);
    this.sequence = randInt(1_000_000, 9_000_000);
    this.sessionId = `mock-${this.exchange.toLowerCase()}-${hex(4)}`;
    this.levels = new Map(); // price ticks (integer) -> quantity
    this.trades = new Map(); // `${side}|${priceTicks}` -> trade level
    this.insideLatest = { buy: 0, sell: 0 };
    this.tradeSeq = 0;
    this.book = null;
    this.lastMeta = null;
    this.update();
  }

  fairMid() {
    return underlyings[this.underlying].price + this.basis;
  }

  randomQty(distance) {
    const [lo, hi] = this.qty;
    // Thicker away from the touch, with some lumpy levels.
    const scale = Math.min(1, 0.25 + distance / 25) * (Math.random() < 0.08 ? 3 : 1);
    return round(Math.max(lo, rand(lo, hi) * scale), this.qtyDecimals);
  }

  update() {
    const mid = this.fairMid();
    const midTicks = Math.round(mid / this.tick);
    const half = this.halfSpreadTicks + (Math.random() < 0.15 ? 1 : 0);
    const bestBid = midTicks - half;
    const bestAsk = midTicks + half + (Math.random() < 0.3 ? 1 : 0);
    const keep = new Map();
    const bids = [];
    const asks = [];
    for (let i = 0; i < BOOK_DEPTH; i++) {
      for (const [ticks, out] of [[bestBid - i, bids], [bestAsk + i, asks]]) {
        let quantity = this.levels.get(ticks);
        if (quantity == null || Math.random() < 0.06 + (i < 3 ? 0.25 : 0)) {
          quantity = this.randomQty(i);
        }
        keep.set(ticks, quantity);
        out.push({ price: round(ticks * this.tick, this.decimals), quantity });
      }
    }
    this.levels = keep;
    this.sequence += randInt(1, 4);
    const ts = nowNs();
    this.lastMeta = { ts };
    const midPrice = (bids[0].price + asks[0].price) / 2;
    this.book = {
      instrument: this.id,
      valid: true,
      bids,
      asks,
      best_bid: bids[0],
      best_ask: asks[0],
      mid: midPrice,
      spread_bps: (asks[0].price - bids[0].price) / midPrice * 10000,
      last_update_ns: ts - randInt(2, 40) * 1e6,
      publisher_sequence: this.sequence,
      trades: [],
      spread_trades: null,
    };
  }

  maybeTrade() {
    if (Math.random() > 0.35) return;
    const n = randInt(1, 3);
    for (let k = 0; k < n; k++) {
      const side = Math.random() < 0.5 ? "buy" : "sell";
      const book = this.book;
      let price;
      const roll = Math.random();
      if (roll < 0.1 && book.asks[0].price - book.bids[0].price > this.tick * 1.5) {
        // A print inside the spread, for the midpoint row.
        price = round((book.asks[0].price + book.bids[0].price) / 2, this.decimals);
      } else {
        const depth = roll < 0.75 ? 0 : randInt(1, 3);
        price = side === "buy" ? book.asks[depth].price : book.bids[depth].price;
      }
      const quantity = round(Math.max(this.qty[0], rand(this.qty[0], this.qty[1]) * rand(0.02, 0.3)), this.qtyDecimals);
      this.recordTrade(side, price, quantity);
    }
  }

  recordTrade(side, price, quantity) {
    const now = nowMs();
    this.tradeSeq += 1;
    const other = side === "buy" ? "sell" : "buy";
    this.trades.delete(`${other}|${price}`);
    const key = `${side}|${price}`;
    let level = this.trades.get(key);
    if (!level || now - level.last_trade_unix_ms >= TRADE_FADE_MS) {
      level = { side, price, quantity: 0, count: 0, last_trade_unix_ms: now, lastSeq: 0 };
      this.trades.set(key, level);
    }
    level.quantity = round(level.quantity + quantity, 8);
    level.count += 1;
    level.last_trade_unix_ms = now;
    level.lastSeq = this.tradeSeq;
  }

  viewerBook(now) {
    for (const [key, level] of this.trades) {
      if (now - level.last_trade_unix_ms >= TRADE_FADE_MS) this.trades.delete(key);
    }
    const levels = Array.from(this.trades.values());
    const trades = levels.map(({ side, price, quantity, count, last_trade_unix_ms }) =>
      ({ side, price, quantity, count, last_trade_unix_ms }));
    const bid = this.book.bids[0].price;
    const ask = this.book.asks[0].price;
    const inside = levels.filter(level => level.price > bid && level.price < ask);
    let spread = null;
    if (inside.length) {
      for (const level of inside) {
        this.insideLatest[level.side] = Math.max(this.insideLatest[level.side], level.lastSeq);
      }
      const last = inside.reduce((a, b) => (b.lastSeq > a.lastSeq ? b : a));
      const same = inside.filter(level => level.side === last.side);
      spread = {
        side: last.side,
        quantity: round(same.reduce((sum, level) => sum + level.quantity, 0), 8),
        count: same.reduce((sum, level) => sum + level.count, 0),
        last_trade_unix_ms: last.last_trade_unix_ms,
      };
    }
    return { ...this.book, trades, spread_trades: spread };
  }

  feed() {
    const ts = this.lastMeta.ts;
    const [exchange, ...rest] = this.id.split(".");
    void rest;
    return {
      feed_id: `${this.id}.default`,
      instrument: this.id,
      exchange,
      channel: "default",
      publisher_sequence: this.sequence,
      publisher_session_id: this.sessionId,
      event_ts_ns: ts - randInt(5, 60) * 1e6,
      received_ts_ns: ts - randInt(2, 4) * 1e6,
      normalized_ts_ns: ts - 1e6,
      published_ts_ns: ts,
    };
  }
}

const markets = new Map(INSTRUMENTS.map(spec => [spec.id, new Market(spec)]));

function stepUnderlyings(dtSeconds) {
  for (const u of Object.values(underlyings)) {
    u.price *= Math.exp(u.vol * Math.sqrt(dtSeconds) * gauss());
  }
}

// ---------------------------------------------------------------------------
// Strategy logs (mirror of strategy_log.rs formatting)
// ---------------------------------------------------------------------------

let nextLogId = 0;
const logs = new Map(); // strategy_id -> lines

const QUOTE_SYMBOLS = ["AUSD", "USDC", "USDT", "USD"];
function splitSymbol(instrument) {
  const symbol = instrument.split(".").pop();
  for (const candidate of [symbol, symbol.endsWith("P") ? symbol.slice(0, -1) : symbol]) {
    for (const quote of QUOTE_SYMBOLS) {
      if (candidate.endsWith(quote) && candidate.length > quote.length) {
        return [candidate.slice(0, -quote.length), quote];
      }
    }
  }
  return [symbol, ""];
}

function formatNumber(value) {
  if (value == null || !Number.isFinite(value)) return "?";
  const text = value.toFixed(8).replace(/0+$/, "").replace(/\.$/, "");
  return text === "-0" ? "0" : text;
}

function formatEntry(entry) {
  const actions = {
    ack: ["ACK SUB", false], cancel_ack: ["ACK CXL", false], modify_ack: ["ACK MOD", false],
    submit: ["SUB", false], cancel: ["CXL", false], modify: ["MOD", false], fill: ["FILL", false],
    expired: ["EXP", false],
    reject: ["SUB", true], cancel_reject: ["CXL", true], modify_reject: ["MOD", true],
  };
  if (entry.kind === "note" || entry.kind === "new_session") return entry.message;
  if (entry.kind === "error") return `ERROR ${entry.message ?? "unknown"}`;
  if (entry.mode_change) return `${entry.mode_change.to === "Stopped" ? "ERROR" : "INFO"} strategy mode ${entry.mode_change.from} -> ${entry.mode_change.to}: ${entry.message}`;
  if (entry.feed_status) return `INFO feed ${entry.instrument} ${entry.feed_status.valid ? "valid" : `invalid: ${entry.feed_status.problems.join(", ")}`}`;
  const action = actions[entry.kind];
  if (!action) return `${entry.kind.toUpperCase()} ${entry.message ?? ""}`;
  const [label, rejected] = action;
  let order;
  if (entry.instrument) {
    const [base, quote] = splitSymbol(entry.instrument);
    const side = entry.side === "buy" ? "Bid" : entry.side === "sell" ? "Ask" : "?";
    order = `${label} ${side} ${formatNumber(entry.quantity)} ${base} @ ${formatNumber(entry.price)} ${quote}`.trimEnd();
  } else {
    order = `${label} ${entry.internal_order_id ?? "unknown order"}`;
  }
  return rejected ? `REJ ${order}: ${entry.message ?? "no reason"}` : order;
}

function entryLevel(kind) {
  if (["reject", "cancel_reject", "modify_reject", "error"].includes(kind)) return "error";
  if (kind === "warn") return "warn";
  return "info";
}

function logLine(strategyId, entry) {
  const line = {
    id: ++nextLogId,
    timestamp_ns: entry.timestamp_ns,
    level: entry.mode_change?.to === "Stopped" ? "error" : entryLevel(entry.kind),
    kind: !LOG_FIELDS && entry.kind === "new_session" ? "note" : entry.kind,
    text: LOG_FIELDS && !NOT_AN_ORDER.includes(entry.kind) ? "" : formatEntry(entry),
    ...(LOG_FIELDS ? {
      session_id: entry.session_id ?? null,
      price: entry.price ?? null,
      quantity: entry.quantity ?? null,
      message: entry.kind === "new_session" ? null : entry.message ?? null,
      replaces_order_id: entry.replaces_order_id ?? null,
      fill_id: entry.kind === "fill" ? `mock:${nextLogId}` : null,
      mode_change: entry.mode_change ?? null,
      feed_status: entry.feed_status ?? null,
    } : null),
    instrument: entry.instrument ?? null,
    side: entry.side ?? null,
    internal_order_id: entry.internal_order_id ?? null,
    transaction_hash: entry.transaction_hash ?? null,
    reject_reason: entry.reject_reason ?? null,
  };
  const lines = logs.get(strategyId) ?? [];
  lines.push(line);
  if (lines.length > LOG_CAPACITY) lines.splice(0, lines.length - LOG_CAPACITY);
  logs.set(strategyId, lines);
  return line;
}

// Lines produced since the last flush, per strategy, broadcast as
// `strategy_log` events.
const pendingLog = new Map();
function emitLog(strategyId, entry, { live = true } = {}) {
  const line = logLine(strategyId, entry);
  if (!live) return;
  const list = pendingLog.get(strategyId) ?? [];
  list.push(line);
  pendingLog.set(strategyId, list);
}

// ---------------------------------------------------------------------------
// Strategies
// ---------------------------------------------------------------------------

const FAKE_WALLETS = [
  "0x00000000000000000000000000000000000De301",
  "0x00000000000000000000000000000000000De302",
  "0x00000000000000000000000000000000000De303",
];

const STRATEGY_SPECS = [
  {
    name: "demo-quoter-1",
    prodId: 9001,
    mode: "Normal",
    onchain: true,
    actors: [
      { actor_id: "Quoter:q1", actor_type: "Quoter", instrument: "KURU2.MONUSDC", valuation: "LinearCombination:fair", ordersPerSide: 2, size: 4000 },
    ],
    // Markets read for valuation only; the status lists them as feeds.
    references: ["COINBASE.MONUSD", "HYPERLIQUID.MONUSDCP"],
    pnlDrift: 0.004, pnlVol: 0.6, drawdownReduce: 250, drawdownShutdown: 600,
    startingPosition: { "KURU2.MONUSDC": 150000 },
    wallet: { instrument: "KURU2.MONUSDC", balances: [["MON", "wallet"], ["USDC", "wallet"], ["MON", "margin"], ["USDC", "margin"]], deposit: "USDC" },
  },
  {
    name: "demo-quoter-2",
    prodId: 9002,
    mode: "ReducePosition",
    onchain: false,
    actors: [
      { actor_id: "Quoter:q1", actor_type: "Quoter", instrument: "HYPERLIQUID.MONUSDCP", valuation: "Microprice:fair", ordersPerSide: 1, size: 12000 },
      { actor_id: "Quoter:q2", actor_type: "Quoter", instrument: "HYPERLIQUID.MONUSDCP", valuation: "LinearCombination:skewed", ordersPerSide: 1, size: 6000 },
    ],
    references: ["COINBASE.MONUSD"],
    pnlDrift: -0.002, pnlVol: 0.9, drawdownReduce: 150, drawdownShutdown: 400,
    startingPosition: { "HYPERLIQUID.MONUSDCP": -2000000 },
    wallet: { instrument: "HYPERLIQUID.MONUSDCP", balances: [["USDC", "account_value"], ["USDC", "withdrawable"]], deposit: "USDC" },
  },
  {
    name: "demo-aggressor-1",
    prodId: 9003,
    mode: "Normal",
    onchain: false,
    actors: [
      { actor_id: "Aggressor:a1", actor_type: "Aggressor", instrument: "HYPERLIQUID.BTCUSDCP", valuation: "LinearCombination:lead", ordersPerSide: 0, size: 0.02 },
    ],
    references: ["COINBASE.BTCUSD", "OKX.BTCUSDTP"],
    pnlDrift: 0.006, pnlVol: 1.4, drawdownReduce: 500, drawdownShutdown: 1200,
    startingPosition: { "HYPERLIQUID.BTCUSDCP": 0 },
    wallet: { instrument: "HYPERLIQUID.BTCUSDCP", balances: [["USDC", "account_value"], ["USDC", "withdrawable"]], deposit: "USDC" },
  },
  // Two markets on two chains, several orders a side, each moved by modifying it.
  {
    name: "demo-maker-1",
    prodId: 9004,
    mode: "Normal",
    onchain: true,
    modifies: true,
    actors: [
      { actor_id: "Quoter:q1", actor_type: "Quoter", instrument: "UNIV3.8453.ETHUSDC_500", valuation: "Microprice:fair", ordersPerSide: 3, size: 0.8 },
      { actor_id: "Quoter:q2", actor_type: "Quoter", instrument: "KURU2.MONUSDC", valuation: "LinearCombination:fair", ordersPerSide: 2, size: 3000 },
    ],
    references: ["COINBASE.MONUSD"],
    pnlDrift: 0.005, pnlVol: 0.5, drawdownReduce: 200, drawdownShutdown: 500,
    startingPosition: { "UNIV3.8453.ETHUSDC_500": 12, "KURU2.MONUSDC": 60000 },
    wallet: { instrument: "UNIV3.8453.ETHUSDC_500", balances: [["ETH", "wallet"], ["USDC", "wallet"]], deposit: "USDC" },
  },
];

class Strategy {
  constructor(spec, index) {
    this.spec = spec;
    this.id = `Strategy:${spec.name}`;
    this.subjectName = spec.name.replace(/-/g, "_");
    this.sessionId = `mock-${hex(8)}`;
    this.sequence = 0;
    this.mode = spec.mode;
    this.pnl = 0;
    this.hwm = 0;
    this.markouts = MARKOUT_HORIZONS.map(h => ({ horizon_seconds: h, markout_quote: 0, fee_quote: 0 }));
    this.submits = 0;
    this.cancels = 0;
    this.fills = 0;
    this.rejects = 0;
    this.cancelRejects = 0;
    this.volume = 0;
    this.gas = spec.onchain ? 0 : null;
    this.positions = new Map(Object.entries(spec.startingPosition));
    this.orderSeq = 0;
    this.activeOrders = [];
    // Answers to recent requests by request_id, so one sent again is not applied twice.
    this.answers = new Map();
    this.recentlyFilled = [];
    this.feedHold = null; // { instrument, kind, untilMs }
    this.walletAddress = FAKE_WALLETS[index % FAKE_WALLETS.length];
    this.fairOffsets = new Map(spec.actors.map(actor => [actor.actor_id, 0]));
    this.history = { intervalNs: HISTORY_SAMPLE_INTERVAL_NS, points: [] };
    this.timestampNs = nowNs();
  }

  instruments() {
    return Array.from(new Set(this.spec.actors.map(actor => actor.instrument)));
  }

  // Every market the strategy reads: the ones it trades, then its references.
  feedInstruments() {
    return Array.from(new Set(this.instruments().concat(this.spec.references || [])));
  }

  // Drift PnL and markouts. Used both for prefilled history and live.
  drift(dtSeconds) {
    const { pnlDrift, pnlVol } = this.spec;
    this.pnl += pnlDrift * dtSeconds + pnlVol * Math.sqrt(dtSeconds) * gauss();
    this.hwm = Math.max(this.hwm, this.pnl);
    for (const [i, markout] of this.markouts.entries()) {
      // Longer horizons drift further from the at-fill markout.
      const drift = (pnlDrift * 0.8 + (i - 2) * 0.0006) * dtSeconds;
      markout.markout_quote += drift + 0.25 * (1 + i * 0.3) * Math.sqrt(dtSeconds) * gauss();
      markout.fee_quote += Math.abs(gauss()) * 0.002 * dtSeconds;
    }
  }

  recordHistory(timestampNs) {
    const points = this.history.points;
    const last = points[points.length - 1];
    if (last && timestampNs < last.timestamp_ns + this.history.intervalNs) return;
    points.push({
      timestamp_ns: timestampNs,
      pnl: round(this.pnl, 2),
      drawdown: round(this.hwm - this.pnl, 2),
      markouts: this.markouts.map(m => round(m.markout_quote - m.fee_quote, 2)),
    });
    if (points.length > HISTORY_CAPACITY) {
      this.history.points = points.filter((_, index) => index % 2 === 0);
      this.history.intervalNs *= 2;
    }
  }

  newOrderId(actor, side) {
    this.orderSeq += 1;
    return `${this.id}|${actor.actor_id}|${side}|${this.orderSeq}`;
  }

  txHash() {
    return this.spec.onchain ? `0x${hex(32)}` : null;
  }

  log(entry, live) {
    emitLog(this.id, { timestamp_ns: this.timestampNs, transaction_hash: null, ...entry }, { live });
  }

  // Quote around the book, fill sometimes, cancel/replace sometimes.
  trade(live = true) {
    const tsNs = this.timestampNs;
    // Orders that were pending move on.
    for (const order of this.activeOrders) {
      if (order.status === "submitted") {
        order.status = "resting";
        order.updated_timestamp = tsNs;
        this.log({ kind: "ack", internal_order_id: order.internal_order_id, instrument: order.instrument, side: order.side, price: order.price, quantity: order.quantity, transaction_hash: this.txHash() }, live);
      }
    }
    this.activeOrders = this.activeOrders.filter(order => {
      if (order.status !== "pending_cancel") return true;
      this.log({ kind: "cancel_ack", internal_order_id: order.internal_order_id, instrument: order.instrument, side: order.side, price: order.price, quantity: order.remaining_quantity, transaction_hash: this.txHash() }, live);
      return false;
    });
    this.recentlyFilled = this.recentlyFilled.filter(order => tsNs - order.updated_timestamp < 3e9);

    this.tradeManual(live);
    if (this.mode === "Stopped") return;
    for (const actor of this.spec.actors) {
      const market = markets.get(actor.instrument);
      const book = market.book;
      if (actor.actor_type === "Aggressor") {
        if (Math.random() < 0.12) {
          const side = Math.random() < 0.5 ? "buy" : "sell";
          const price = side === "buy" ? book.asks[0].price : book.bids[0].price;
          const id = this.newOrderId(actor, side);
          this.submits += 1;
          this.log({ kind: "submit", internal_order_id: id, instrument: actor.instrument, side, price, quantity: actor.size }, live);
          if (Math.random() < 0.15) {
            this.rejects += 1;
            this.log({ kind: "reject", internal_order_id: id, instrument: actor.instrument, side, price, quantity: actor.size, message: "price moved past the order's limit (IOC not filled)", reject_reason: "would_not_fill" }, live);
          } else if (Math.random() < 0.1) {
            this.log({ kind: "expired", internal_order_id: id, instrument: actor.instrument, side, price, quantity: actor.size }, live);
          } else {
            this.fill(actor, { internal_order_id: id, side, price, quantity: actor.size, order_type: "limit", time_in_force: "ioc", created_timestamp: tsNs }, live);
          }
        }
        continue;
      }
      // Quoter: keep `ordersPerSide` orders per side a few ticks off the touch.
      for (const side of ["buy", "sell"]) {
        const mine = this.activeOrders.filter(order => order.actor_id === actor.actor_id && order.side === side);
        const reduceOnly = this.mode === "ReducePosition";
        const position = this.positions.get(actor.instrument) ?? 0;
        const wanted = reduceOnly && ((side === "buy" && position >= 0) || (side === "sell" && position <= 0)) ? 0 : actor.ordersPerSide;
        // Fill the order nearest the touch now and then.
        const nearest = mine.filter(order => order.status === "resting")
          .sort((a, b) => side === "buy" ? b.price - a.price : a.price - b.price)[0];
        if (nearest && Math.random() < 0.07) {
          const partial = Math.random() < 0.5;
          const qty = round(partial ? nearest.remaining_quantity * rand(0.2, 0.6) : nearest.remaining_quantity, market.qtyDecimals);
          if (qty > 0) {
            this.fill(actor, nearest, live, qty);
            if (!partial || nearest.remaining_quantity <= 0) {
              this.activeOrders = this.activeOrders.filter(order => order !== nearest);
            }
            if (Math.random() < 0.3) {
              this.cancelRejects += 1;
              this.log({ kind: "cancel_reject", internal_order_id: nearest.internal_order_id, instrument: actor.instrument, side, price: nearest.price, quantity: qty, message: "order already filled", reject_reason: "order_already_filled" }, live);
            }
          }
        }
        // Requote one order if it drifted off the book or at random.
        const touch = side === "buy" ? book.bids[0].price : book.asks[0].price;
        for (const order of mine) {
          if (!this.activeOrders.includes(order)) continue; // filled just now
          const ticksAway = Math.abs(order.price - touch) / market.tick;
          if (order.status === "resting" && (ticksAway > 6 || Math.random() < 0.05 || mine.length > wanted)) {
            if (this.spec.modifies && mine.length <= wanted) {
              this.modify(actor, order, live);
              continue;
            }
            order.status = "pending_cancel";
            order.updated_timestamp = tsNs;
            this.cancels += 1;
            this.log({ kind: "cancel", internal_order_id: order.internal_order_id, instrument: order.instrument, side, price: order.price, quantity: order.remaining_quantity }, live);
          }
        }
        const live_ = this.activeOrders.filter(order => order.actor_id === actor.actor_id && order.side === side && order.status !== "pending_cancel");
        for (let k = live_.length; k < wanted; k++) {
          const offsetTicks = 1 + k * 2 + randInt(0, 1);
          const levelPrice = side === "buy" ? book.bids[Math.min(offsetTicks, BOOK_DEPTH - 1)].price : book.asks[Math.min(offsetTicks, BOOK_DEPTH - 1)].price;
          const quantity = round(actor.size * rand(0.8, 1.2), market.qtyDecimals);
          const order = {
            internal_order_id: this.newOrderId(actor, side),
            venue_order_id: String(randInt(10_000_000, 99_999_999)),
            actor_id: actor.actor_id,
            instrument: actor.instrument,
            side,
            order_type: "limit",
            time_in_force: "post_only",
            price: levelPrice,
            quantity,
            remaining_quantity: quantity,
            filled_quantity: 0,
            fee_quote: 0,
            status: "submitted",
            created_timestamp: tsNs,
            updated_timestamp: tsNs,
          };
          this.activeOrders.push(order);
          this.submits += 1;
          if (this.spec.onchain) this.gas += rand(0.002, 0.006);
          this.log({ kind: "submit", internal_order_id: order.internal_order_id, instrument: order.instrument, side, price: order.price, quantity }, live);
          if (Math.random() < 0.02) {
            this.rejects += 1;
            this.activeOrders.pop();
            this.log({ kind: "reject", internal_order_id: order.internal_order_id, instrument: order.instrument, side, price: order.price, quantity, message: "post-only order would cross the book", reject_reason: "post_only_would_cross" }, live);
          }
        }
      }
    }
  }

  // Manual orders: cancelled when the strategy stops, filled when the market reaches them.
  tradeManual(live) {
    for (const order of this.activeOrders) {
      if (order.actor_id !== MANUAL_ACTOR || order.status !== "resting") continue;
      if (this.mode === "Stopped") {
        order.status = "pending_cancel";
        this.cancels += 1;
        this.log({ kind: "cancel", internal_order_id: order.internal_order_id, instrument: order.instrument, side: order.side, price: order.price, quantity: order.remaining_quantity }, live);
        continue;
      }
      const market = markets.get(order.instrument);
      const touch = order.side === "buy" ? market.book.bids[0].price : market.book.asks[0].price;
      const reached = order.side === "buy" ? order.price >= touch : order.price <= touch;
      if (reached && Math.random() < 0.25) {
        const qty = round(Math.min(order.remaining_quantity, order.quantity * rand(0.3, 1)), market.qtyDecimals);
        if (qty > 0) this.fill({ actor_id: MANUAL_ACTOR, instrument: order.instrument }, order, live, qty);
      }
    }
    this.activeOrders = this.activeOrders.filter(order => order.actor_id !== MANUAL_ACTOR || order.remaining_quantity > 0);
  }

  // A limit set at or under the drawdown acts at once. Later drift does not
  // trip one here, so the demo stays as it was left.
  applyLimits() {
    const { drawdownReduce: reduce, drawdownShutdown: shutdown } = this.spec;
    const drawdown = this.hwm - this.pnl;
    if (this.mode === "Stopped") return;
    if (shutdown > 0 && drawdown >= shutdown) changeMode(this, "Stopped", `drawdown ${drawdown.toFixed(4)} reached drawdown_shutdown ${shutdown}`, "drawdown_shutdown");
    else if (reduce > 0 && drawdown >= reduce && this.mode !== "ReducePosition") changeMode(this, "ReducePosition", `drawdown ${drawdown.toFixed(4)} reached drawdown_reduce ${reduce}`, "drawdown_reduce");
  }

  // A control, answered as the strategy answers on its control subject.
  control(body) {
    const id = typeof body.request_id === "string" ? body.request_id : null;
    if (id && this.answers.has(id)) return this.answers.get(id);
    let refusal = null;
    switch (body.command) {
      case "set_mode":
        if (!["Normal", "ReducePosition", "Stopped"].includes(body.mode)) refusal = `unknown mode ${body.mode}`;
        else this.mode = body.mode;
        break;
      case "set_drawdown_params": {
        const { drawdown_reduce: reduce, drawdown_shutdown: shutdown } = body;
        if (![reduce, shutdown].every(value => Number.isFinite(value) && value >= 0)) refusal = "drawdown limits must be 0 or more";
        else if (reduce > 0 && shutdown > 0 && reduce > shutdown) refusal = "drawdown_reduce must be less than or equal to drawdown_shutdown";
        else {
          this.spec.drawdownReduce = reduce;
          this.spec.drawdownShutdown = shutdown;
          this.applyLimits();
        }
        break;
      }
      case "reset_high_water_mark":
        this.hwm = this.pnl;
        break;
      case "place_order":
        refusal = this.placeManual(body);
        break;
      case "cancel_order": {
        const order = this.activeOrders.find(o => o.internal_order_id === body.internal_order_id);
        if (!order || order.actor_id !== MANUAL_ACTOR) refusal = "no manual order with that id";
        else this.cancelManual([order]);
        break;
      }
      case "cancel_manual_orders":
        this.cancelManual(this.activeOrders.filter(o => o.actor_id === MANUAL_ACTOR && o.instrument === body.instrument));
        break;
      default:
        refusal = `invalid control command: ${body.command}`;
    }
    const answer = { accepted: refusal == null, message: refusal ?? "applied", status: this.status() };
    if (id) {
      this.answers.set(id, answer);
      if (this.answers.size > 256) this.answers.delete(this.answers.keys().next().value);
    }
    return answer;
  }

  cancelManual(orders) {
    for (const order of orders) {
      if (order.status === "pending_cancel") continue;
      order.status = "pending_cancel";
      order.updated_timestamp = this.timestampNs;
      this.cancels += 1;
      this.log({ kind: "cancel", internal_order_id: order.internal_order_id, instrument: order.instrument, side: order.side, price: order.price, quantity: order.remaining_quantity }, true);
    }
  }

  // The same checks the strategy makes before a manual order reaches the venue.
  placeManual(body) {
    const { instrument, side } = body;
    if (!this.instruments().includes(instrument)) return `${instrument} is not traded by this strategy`;
    if (side !== "buy" && side !== "sell") return "side must be buy or sell";
    if (this.mode === "Stopped") return "the strategy is stopped: manual orders are refused";
    const market = markets.get(instrument);
    const price = Number(body.price);
    const quantity = round(Number(body.quantity), market.qtyDecimals);
    if (!(price > 0) || Math.abs(price / market.tick - Math.round(price / market.tick)) > 1e-6) return `price ${body.price} is not on the ${market.tick} tick`;
    if (!(quantity > 0)) return "quantity must be above 0";
    const position = this.positions.get(instrument) ?? 0;
    if (this.mode === "ReducePosition" && !(side === "buy" ? position < 0 && quantity <= -position : position > 0 && quantity <= position)) {
      return "the strategy is reducing its position: only an order that lowers it is taken";
    }
    if (this.activeOrders.filter(o => o.actor_id === MANUAL_ACTOR).length >= MANUAL_MAX_OPEN) return `at most ${MANUAL_MAX_OPEN} manual orders may be open`;
    const crosses = side === "buy" ? price >= market.book.asks[0].price : price <= market.book.bids[0].price;
    if (body.post_only && crosses) return "post-only order would cross the book";
    const tsNs = this.timestampNs;
    const order = {
      internal_order_id: this.newOrderId({ actor_id: MANUAL_ACTOR }, side),
      venue_order_id: String(randInt(10_000_000, 99_999_999)),
      actor_id: MANUAL_ACTOR,
      instrument,
      side,
      order_type: "limit",
      time_in_force: body.post_only ? "post_only" : "gtc",
      price,
      quantity,
      remaining_quantity: quantity,
      filled_quantity: 0,
      fee_quote: 0,
      status: "submitted",
      created_timestamp: tsNs,
      updated_timestamp: tsNs,
    };
    this.activeOrders.push(order);
    this.submits += 1;
    this.log({ kind: "submit", internal_order_id: order.internal_order_id, instrument, side, price, quantity }, true);
    return null;
  }

  /** Moves a resting order by a few ticks: a new order takes its place, and the log has one line for both. */
  modify(actor, order, live) {
    const { book } = markets.get(order.instrument);
    const levels = order.side === "buy" ? book.bids : book.asks;
    const moved = {
      ...order,
      internal_order_id: this.newOrderId(actor, order.side),
      price: levels[randInt(1, 5)].price,
      quantity: order.remaining_quantity,
      filled_quantity: 0,
      fee_quote: 0,
      created_timestamp: this.timestampNs,
      updated_timestamp: this.timestampNs,
    };
    this.activeOrders[this.activeOrders.indexOf(order)] = moved;
    this.submits += 1;
    this.cancels += 1;
    this.log({
      kind: "modify_ack", internal_order_id: moved.internal_order_id, replaces_order_id: order.internal_order_id, instrument: moved.instrument,
      side: moved.side, price: moved.price, quantity: moved.quantity, transaction_hash: this.txHash(),
    }, live);
  }

  fill(actor, order, live, qty = order.quantity) {
    const market = markets.get(actor.instrument);
    const signed = order.side === "buy" ? qty : -qty;
    this.positions.set(actor.instrument, round((this.positions.get(actor.instrument) ?? 0) + signed, market.qtyDecimals));
    const fee = round(qty * order.price * 0.0001, 6);
    this.fills += 1;
    this.volume += qty * order.price;
    order.filled_quantity = round((order.filled_quantity ?? 0) + qty, 8);
    order.remaining_quantity = round(Math.max(0, (order.remaining_quantity ?? order.quantity) - qty), 8);
    order.fee_quote = round((order.fee_quote ?? 0) + fee, 6);
    order.updated_timestamp = this.timestampNs;
    this.log({ kind: "fill", internal_order_id: order.internal_order_id, instrument: actor.instrument, side: order.side, price: order.price, quantity: qty, transaction_hash: this.txHash() }, live);
    if (order.remaining_quantity <= 0) {
      this.recentlyFilled.push({
        venue_order_id: null,
        actor_id: actor.actor_id,
        instrument: actor.instrument,
        order_type: "limit",
        time_in_force: "gtc",
        ...order,
        status: "filled",
      });
    }
    // The fill also shows as a market trade on the ladder.
    if (live) market.recordTrade(order.side === "buy" ? "sell" : "buy", order.price, qty);
  }

  maybeFeedHold() {
    const now = nowMs();
    if (this.feedHold && now >= this.feedHold.untilMs) {
      if (LOG_FIELDS) this.log({ kind: "feed_status", instrument: this.feedHold.instrument, feed_status: { valid: true, problems: [] } }, true);
      this.feedHold = null;
    }
    if (!this.feedHold && Math.random() < 0.01) {
      this.feedHold = { instrument: pick(this.feedInstruments()), kind: pick(["stale", "gapped", "crossed"]), untilMs: now + randInt(3000, 7000) };
      this.log({ kind: "warn", message: `feed ${this.feedHold.instrument} ${this.feedHold.kind}; holding orders` }, true);
      if (LOG_FIELDS) this.log({ kind: "feed_status", instrument: this.feedHold.instrument, feed_status: { valid: false, problems: [this.feedHold.kind] } }, true);
    }
  }

  status() {
    const feeds = this.feedInstruments().map(instrument => {
      const hold = this.feedHold?.instrument === instrument ? this.feedHold.kind : null;
      return { instrument, valid: !hold, stale: hold === "stale", crossed: hold === "crossed", gapped: hold === "gapped" };
    });
    const actors = this.spec.actors.map(actor => {
      const mid = markets.get(actor.instrument).book.mid;
      const offset = this.fairOffsets.get(actor.actor_id);
      const value = round(mid * (1 + offset / 10000), markets.get(actor.instrument).decimals + 2);
      return {
        actor_id: actor.actor_id,
        actor_type: actor.actor_type,
        instrument: actor.instrument,
        valuation: actor.valuation,
        fair_value: value,
        fair_value_number: value,
        fair_value_is_valid: true,
      };
    });
    const primary = actors[0];
    const now = nowMs();
    const wallet = this.walletSnapshot(now);
    return {
      schema_version: 1,
      message_type: "strategy_status",
      strategy_id: this.id,
      prod_strategy_id: this.spec.prodId,
      session_id: this.sessionId,
      status_subject: `strategy.${this.subjectName}.status`,
      control_subject: `strategy.${this.subjectName}.control`,
      timestamp_ns: this.timestampNs,
      sequence: this.sequence,
      received_unix_ms: now,
      wallet,
      wallets: [wallet],
      mode: this.mode,
      positions: Array.from(this.positions, ([instrument, position]) => ({
        instrument,
        position,
        starting_position: this.spec.startingPosition[instrument] ?? 0,
      })),
      pnl: round(this.pnl, 2),
      high_water_mark: round(this.hwm, 2),
      drawdown: round(this.hwm - this.pnl, 2),
      drawdown_reduce: this.spec.drawdownReduce,
      drawdown_shutdown: this.spec.drawdownShutdown,
      pnl_mark_valid: true,
      fair_value: primary ? primary.fair_value_number : null,
      submit_actions_sent: this.submits,
      cancel_actions_sent: this.cancels,
      fills: this.fills,
      rejects: this.rejects,
      cancel_rejects: this.cancelRejects,
      fill_volume_quote: round(this.volume, 2),
      gas_spent_mon: this.gas == null ? null : round(this.gas, 4),
      markouts: this.markouts.map(m => ({ horizon_seconds: m.horizon_seconds, markout_quote: round(m.markout_quote, 2), fee_quote: round(m.fee_quote, 2) })),
      feeds_valid: feeds.every(feed => feed.valid),
      feeds,
      actors,
      active_orders: this.activeOrders.map(order => ({ ...order })),
      recently_filled_orders: this.recentlyFilled.map(order => ({ ...order })),
    };
  }

  walletSnapshot(now) {
    const { instrument, balances, deposit } = this.spec.wallet;
    const position = this.positions.get(instrument) ?? 0;
    const mid = markets.get(instrument).book.mid;
    const quoteBalance = 25000 + this.pnl;
    return {
      address: this.walletAddress,
      instrument,
      balances: balances.map(([asset, kind]) => ({
        asset,
        kind,
        amount: (asset === "USDC" ? quoteBalance * (kind === "withdrawable" ? 0.62 : 1) : Math.max(0, position) * (kind === "margin" ? 0.1 : 0.9)).toFixed(asset === "USDC" ? 2 : 0),
      })),
      // Spot: base at the mark plus quote. Perpetuals: collateral only, as the strategies report it.
      deposit_value: { currency: deposit, amount: round(instrument.endsWith("P") ? quoteBalance : quoteBalance + position * mid, 2) },
      // Topped up to 400 MON whenever it nears empty, so it runs low now and then.
      native_balance: this.spec.onchain ? (400 - ((this.gas ?? 0) % 380)).toFixed(4) : null,
      updated_unix_ms: now - (now % 30000),
      error: null,
    };
  }

  // Live tick, once a second.
  tick() {
    this.timestampNs = nowNs();
    this.sequence += 1;
    for (const [id, offset] of this.fairOffsets) {
      this.fairOffsets.set(id, Math.max(-15, Math.min(15, offset * 0.95 + gauss() * 1.2)));
    }
    this.drift(1);
    this.maybeFeedHold();
    this.trade(true);
    this.recordHistory(this.timestampNs);
  }
}

const strategies = STRATEGY_SPECS.map((spec, index) => new Strategy(spec, index));

// ---------------------------------------------------------------------------
// Incidents (MOCK_INCIDENTS=1)
// ---------------------------------------------------------------------------

// Mirrors `log_mode_changes`: an error line when a change stops the strategy,
// an info line otherwise, both "strategy mode <from> -> <to>: <reason>".
function changeMode(strategy, to, reason, code) {
  const from = strategy.mode;
  strategy.mode = to;
  emitLog(strategy.id, LOG_FIELDS
    ? { kind: "mode_change", message: reason, mode_change: { from, to, reason: code }, timestamp_ns: nowNs() }
    : { kind: to === "Stopped" ? "error" : "info", message: `strategy mode ${from} -> ${to}: ${reason}`, timestamp_ns: nowNs() });
}

if (process.env.MOCK_INCIDENTS === "1") {
  const target = strategies.find(strategy => strategy.spec.name === "demo-quoter-2");
  const CYCLE_MS = 4 * 60_000;
  const run = () => {
    const shutdown = target.spec.drawdownShutdown;
    changeMode(target, "Stopped", `drawdown ${(shutdown + 12.5).toFixed(4)} reached drawdown_shutdown ${shutdown}`, "drawdown_shutdown");
    setTimeout(() => {
      // A restart: new session, and a strategy always starts Stopped.
      target.sessionId = `mock-${hex(8)}`;
      target.mode = "Stopped";
      emitLog(target.id, { timestamp_ns: nowNs(), kind: "new_session", session_id: target.sessionId, message: `new session ${target.sessionId}` });
      setTimeout(() => changeMode(target, "Normal", "set by control command", "control_command"), 45_000);
    }, 40_000);
  };
  setTimeout(run, 30_000);
  setInterval(run, CYCLE_MS);
}

// Prefill: about 3 hours of history at 5s and some log lines, so the chart
// and log have something to show at once.
(function prefill() {
  const steps = 3 * 3600 / 5;
  const end = nowNs();
  for (const strategy of strategies) {
    emitLog(strategy.id, { timestamp_ns: end - steps * HISTORY_SAMPLE_INTERVAL_NS, kind: "info", message: `mock session ${strategy.sessionId} started (synthetic data)` }, { live: false });
  }
  for (let i = steps; i > 0; i--) {
    // The last ~10 minutes of steps also move the books and trade, for log
    // history.
    const trading = i < 120;
    if (trading) {
      stepUnderlyings(5);
      for (const market of markets.values()) market.update();
    }
    for (const strategy of strategies) {
      strategy.timestampNs = end - i * HISTORY_SAMPLE_INTERVAL_NS;
      strategy.drift(5);
      strategy.recordHistory(strategy.timestampNs);
      if (trading) strategy.trade(false);
    }
  }
  for (const strategy of strategies) {
    strategy.sequence = steps;
    strategy.timestampNs = end;
  }
})();

// ---------------------------------------------------------------------------
// Ladder interest (which books snapshots carry)
// ---------------------------------------------------------------------------

const openInterest = new Map(); // instrument -> open stream count
const released = new Map(); // instrument -> ms released

function requestedInstruments() {
  const now = nowMs();
  for (const [instrument, at] of released) {
    if (now - at >= LADDER_RELEASE_GRACE_MS) released.delete(instrument);
  }
  return new Set([...openInterest.keys(), ...released.keys()]);
}

function parseLadderInstruments(raw) {
  const valid = part => part.length > 0 && part.length <= 64 && /^[A-Za-z0-9_-]+$/.test(part);
  return new Set(String(raw || "").split(",")
    .filter(instrument => {
      const dot = instrument.indexOf(".");
      if (dot < 0) return false;
      const venue = instrument.slice(0, dot);
      const symbol = instrument.slice(dot + 1);
      return valid(venue) && symbol.length <= 64 && symbol.split(".").every(valid);
    })
    .map(instrument => instrument.toUpperCase())
    .slice(0, 256));
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

let snapshotSequence = 0;
let version = 0;
let lastChange = "status";
const status = {
  environment: "mock",
  connection: "connected",
  message: "mock data (synthetic) - not a live feed",
  nats_url: "mock://synthetic (no NATS)",
  subjects: ["md.*.*.*"],
  updated_unix_ms: nowMs(),
};

function snapshot({ full = false } = {}) {
  const now = nowMs();
  const wanted = requestedInstruments();
  const shown = Array.from(markets.values()).filter(market => wanted.has(market.id))
    .sort((a, b) => a.id.localeCompare(b.id));
  const snap = {};
  if (full) snap.available_instruments = Array.from(markets.keys()).sort();
  Object.assign(snap, {
    sequence: snapshotSequence,
    now_unix_ms: now,
    book_depth: BOOK_DEPTH,
    status: { ...status },
    feeds: shown.map(market => market.feed()),
    books: shown.map(market => market.viewerBook(now)),
    strategies: strategyStatuses.slice(),
  });
  return snap;
}

let strategyStatuses = strategies.map(strategy => strategy.status());

const sse = (event, value) => `event: ${event}\ndata: ${JSON.stringify(value)}\n\n`;

// ---------------------------------------------------------------------------
// Simulation loops
// ---------------------------------------------------------------------------

const clients = new Set();

function push(client, data) {
  if (client.res.writableLength > SSE_MAX_BUFFERED_BYTES) {
    client.res.destroy();
    return;
  }
  client.res.write(data);
}

function changed(event) {
  version += 1;
  lastChange = event;
}

setInterval(() => {
  stepUnderlyings(0.25);
  for (const market of markets.values()) {
    if (Math.random() < 0.85) market.update();
    market.maybeTrade();
  }
  snapshotSequence += 1;
  status.updated_unix_ms = nowMs();
  changed("books");
}, 250);

setInterval(() => {
  for (const strategy of strategies) strategy.tick();
  strategyStatuses = strategies.map(strategy => strategy.status());
  snapshotSequence += 1;
  changed("strategies");
  for (const [strategyId, lines] of pendingLog) {
    if (lines.length === 0) continue;
    const event = sse("strategy_log", { strategy_id: strategyId, lines });
    for (const client of clients) push(client, event);
  }
  pendingLog.clear();
}, 1000);

setInterval(() => {
  const now = nowMs();
  for (const client of clients) {
    if (client.seen !== version) {
      client.seen = version;
      push(client, sse(lastChange, snapshot()));
      client.lastWrite = now;
    } else if (now - client.lastWrite >= SSE_KEEPALIVE_MS) {
      push(client, ": keepalive\n\n");
      client.lastWrite = now;
    }
  }
}, SSE_UPDATE_INTERVAL_MS);

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

function corsHeaders(req) {
  const origin = req.headers.origin;
  if (!origin) return {};
  const authority = origin.split("://")[1]?.split("/")[0];
  if (authority && authority.toLowerCase() === String(req.headers.host || "").trim().toLowerCase()) {
    return { "Access-Control-Allow-Origin": origin, "Access-Control-Allow-Credentials": "true", Vary: "Origin" };
  }
  return null;
}

function send(res, code, type, body, headers = {}) {
  const buffer = Buffer.isBuffer(body) ? body : Buffer.from(body);
  res.writeHead(code, {
    "Content-Type": type,
    ...headers,
    "Content-Length": buffer.length,
    "Cache-Control": "no-store",
    Connection: "close",
  });
  res.end(buffer);
}

const JSON_TYPE = "application/json; charset=utf-8";
const TEXT_TYPE = "text/plain; charset=utf-8";

// As the viewer: a request it cannot read is refused with 502 before any
// strategy sees it; otherwise the strategy's own answer comes back.
function answerControl(res, cors, text) {
  let body;
  try {
    body = JSON.parse(text);
  } catch {
    return refuseControl(res, cors, 502, "strategy control request is not valid JSON");
  }
  if (typeof body?.strategy_id !== "string") return refuseControl(res, cors, 502, "strategy control request is missing strategy_id");
  if (!("command" in body)) return refuseControl(res, cors, 502, "strategy control request is missing command");
  const strategy = strategies.find(s => s.id === body.strategy_id);
  if (!strategy) return refuseControl(res, cors, 502, `no answer from ${body.strategy_id}: timed out`);
  return send(res, 200, JSON_TYPE, JSON.stringify(strategy.control(body)), cors);
}

function refuseControl(res, cors, code, message) {
  return send(res, code, JSON_TYPE, JSON.stringify({ accepted: false, message }), cors);
}

const jobs = LOOPBACK_HOST.test(HOST) ? createSimulationJobs() : null;
export const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://localhost");
  if (jobs && (url.pathname === "/simulations/jobs" || url.pathname.startsWith("/simulations/jobs/"))) {
    void jobs.handle(req, res, url.pathname).catch(() => res.destroy());
    return;
  }
  const cors = corsHeaders(req);
  if (cors === null) return send(res, 403, TEXT_TYPE, "forbidden\n");
  if (req.method === "OPTIONS") {
    return send(res, 204, TEXT_TYPE, "", {
      ...cors,
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Accept, Content-Type, X-Control-Token",
      "Access-Control-Max-Age": "600",
    });
  }
  if (req.method === "POST") {
    if (url.pathname === "/strategy-control" && CONTROL_TOKEN && req.headers["x-control-token"] === CONTROL_TOKEN) {
      const chunks = [];
      req.on("data", chunk => chunks.push(chunk));
      req.on("end", () => answerControl(res, cors, Buffer.concat(chunks).toString("utf8")));
      return;
    }
    req.resume();
    if (url.pathname === "/strategy-control") {
      if (!CONTROL_TOKEN) return refuseControl(res, cors, 403, "strategy control is disabled: the viewer runs with --read-only");
      return refuseControl(res, cors, 403, "strategy control requires a valid X-Control-Token header");
    }
    return send(res, 404, TEXT_TYPE, "not found\n");
  }
  if (req.method !== "GET") return send(res, 405, TEXT_TYPE, "method not allowed\n");

  switch (url.pathname) {
    case "/":
    case "/index.html":
      try {
        const page = indexHtml();
        const embed = EMBED_TOKEN && LOOPBACK_HOST.test(req.headers.host ?? "");
        return send(res, 200, "text/html; charset=utf-8", embed ? page.replace("<head>", `<head><meta name="live-viewer-control-token" content="${CONTROL_TOKEN}">`) : page);
      } catch (error) {
        return send(res, 500, TEXT_TYPE, `${error}\n`);
      }
    case "/state.json":
      return send(res, 200, JSON_TYPE, JSON.stringify(snapshot({ full: true })), cors);
    case "/strategy-log": {
      const strategyId = url.searchParams.get("strategy_id") || "";
      return send(res, 200, JSON_TYPE, JSON.stringify({ strategy_id: strategyId, lines: logs.get(strategyId) || [] }), cors);
    }
    case "/strategy-history": {
      const strategyId = url.searchParams.get("strategy_id") || "";
      const strategy = strategies.find(s => s.id === strategyId);
      const body = {
        strategy_id: strategyId,
        session_id: strategy ? strategy.sessionId : "",
        sample_interval_ms: (strategy ? strategy.history.intervalNs : HISTORY_SAMPLE_INTERVAL_NS) / 1e6,
        capacity: HISTORY_CAPACITY,
        horizons_seconds: strategy ? MARKOUT_HORIZONS.slice() : [],
        points: strategy ? strategy.history.points : [],
      };
      return send(res, 200, JSON_TYPE, JSON.stringify(body), cors);
    }
    case "/events": {
      const instruments = parseLadderInstruments(url.searchParams.get("instruments"));
      for (const instrument of instruments) {
        openInterest.set(instrument, (openInterest.get(instrument) || 0) + 1);
        released.delete(instrument);
      }
      req.socket.setNoDelay(true);
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-store",
        Vary: "Accept-Encoding",
        Connection: "keep-alive",
        "X-Accel-Buffering": "no",
        ...cors,
      });
      const client = { res, seen: version, lastWrite: nowMs() };
      res.write(sse("snapshot", snapshot({ full: true })));
      clients.add(client);
      const close = () => {
        if (!clients.delete(client)) return;
        for (const instrument of instruments) {
          const count = (openInterest.get(instrument) || 1) - 1;
          if (count <= 0) {
            openInterest.delete(instrument);
            released.set(instrument, nowMs());
          } else {
            openInterest.set(instrument, count);
          }
        }
      };
      req.on("close", close);
      res.on("error", close);
      return;
    }
    case "/healthz":
      return send(res, 200, TEXT_TYPE, "ok\n");
    case "/simulations":
      return send(res, 200, JSON_TYPE, JSON.stringify(simulationList()), cors);
    default: {
      // One case's results: /simulations/<run>--<case>.
      if (url.pathname.startsWith("/simulations/")) {
        const detail = simulationDetail(decodeURIComponent(url.pathname.slice("/simulations/".length)));
        return detail ? send(res, 200, JSON_TYPE, JSON.stringify(detail), cors) : send(res, 404, TEXT_TYPE, "no such simulation\n");
      }
      return send(res, 404, TEXT_TYPE, "not found\n");
    }
  }
});

server.once("close", () => jobs?.close());
server.listen(PORT, HOST, () => {
  if (PORT === 0) return; // The desktop launcher reports the result of its readiness check.
  const base = `http://${HOST}:${PORT}/`;
  console.log(`Mock LiveViewer (synthetic data, ${CONTROL_TOKEN ? "controls need its token" : "read-only"}): ${base}`);
  console.log(`With every ladder open: ${base}?markets=${Array.from(markets.keys()).join(",")}&chart=demo-quoter-1&log=demo-quoter-1`);
});
