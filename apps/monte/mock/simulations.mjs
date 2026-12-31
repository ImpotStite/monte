// SYNTHETIC simulation results, shaped as the viewer would serve what
// `strategy_simulation` writes for each case: its summary JSON
// (crates/runtime/src/strategy_simulation/summary.rs), its states CSV
// (timestamp, pnl, drawdown, fair value) cut down to a chartable size, its
// fills, and its submits, cancels and rejects counted by hour.
//
// Every number is made up, from a seeded random walk, so the same request
// always answers the same.

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
/** States kept per case, as the viewer keeps its live history. */
const STATE_POINTS = 2000;

function random(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function normal(rand) {
  const u = Math.max(rand(), 1e-12);
  return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * rand());
}

const REJECT_REASONS = ["post_only_would_cross", "rate_limited", "insufficient_margin", "stale_quote", "price_out_of_band"];

/**
 * One case, simulated: a fair value walking, fills arriving at our quotes,
 * inventory pulled back toward flat, and PnL marked to the fair value.
 */
function simulateCase(spec, run, seed) {
  const rand = random(seed);
  const start = run.startMs;
  const end = run.endMs;
  const step = (end - start) / STATE_POINTS;
  const stepVol = spec.vol * Math.sqrt(step / DAY_MS);
  let fv = spec.price;
  let position = 0;
  let cash = 0;
  let fees = 0;
  let gas = 0;
  let hwm = 0;
  let maxDrawdown = 0;
  let minPos = 0;
  let maxPos = 0;
  let volume = 0;
  let passVolume = 0;
  // The PnL taken apart: the edge quoted against the fair value at each fill,
  // what the price took back within 16s of it, and the fees.
  let spread = 0;
  let adverseTotal = 0;
  const states = [];
  const fills = [];
  const hours = new Map();
  const reasons = new Map();
  const hourOf = t => Math.floor(t / HOUR_MS) * HOUR_MS;
  const bucket = t => {
    const key = hourOf(t);
    let entry = hours.get(key);
    if (!entry) hours.set(key, (entry = { timestamp_ns: key * 1e6, submits: 0, cancels: 0, rejects: 0 }));
    return entry;
  };

  for (let i = 0; i <= STATE_POINTS; i++) {
    const t = start + i * step;
    // A regime change two thirds through: the market trends, and a quoter that
    // leans the wrong way pays for it.
    const drift = i > STATE_POINTS * 0.62 && i < STATE_POINTS * 0.74 ? spec.trend * stepVol : 0;
    fv *= Math.exp(stepVol * normal(rand) + drift);
    const activity = bucket(t);
    const quotes = 2 + Math.floor(rand() * 4);
    activity.submits += quotes;
    activity.cancels += Math.max(0, quotes - 1 - Math.floor(rand() * 2));
    if (rand() < spec.rejectRate * quotes) {
      activity.rejects += 1;
      const reason = REJECT_REASONS[Math.floor(Math.pow(rand(), 2) * REJECT_REASONS.length)];
      reasons.set(reason, (reasons.get(reason) ?? 0) + 1);
    }
    if (rand() < spec.fillRate) {
      // Inventory leans the next fill back toward flat; skew makes it lean harder.
      const lean = Math.tanh((position / spec.maxPos) * (1 + spec.skew));
      const side = rand() < 0.5 + 0.35 * lean ? "sell" : "buy";
      const passive = rand() < spec.passive;
      const half = (spec.halfSpreadBps / 1e4) * fv;
      const sign = side === "buy" ? 1 : -1;
      const price = passive ? fv - sign * half : fv + sign * half * 0.6;
      const size = spec.size * (0.4 + rand() * 0.9);
      const notional = price * size;
      const fee = notional * (passive ? spec.makerFeeBps : spec.takerFeeBps) / 1e4;
      // What the fill is worth 16s later: the edge we quoted, less what the
      // market took back (worse when the price is trending through us).
      const adverse = (drift !== 0 ? 2.2 : 1) * spec.adverseBps / 1e4 * fv * size * (0.5 + rand());
      const markout = sign * (fv - price) * size - adverse - fee;
      spread += sign * (fv - price) * size;
      adverseTotal += adverse;
      position += sign * size;
      cash -= sign * notional;
      fees += fee;
      volume += notional;
      if (passive) passVolume += notional;
      if (spec.gasPerFill) gas += spec.gasPerFill * (0.7 + rand() * 0.6);
      minPos = Math.min(minPos, position);
      maxPos = Math.max(maxPos, position);
      fills.push({
        timestamp_ns: Math.round((t + rand() * step) * 1e6),
        instrument: spec.instrument,
        side,
        price: Number(price.toPrecision(7)),
        size: Number(size.toPrecision(5)),
        passive,
        fee: Number(fee.toFixed(4)),
        markout_16s: Number(markout.toFixed(4)),
      });
    }
    const pnl = cash + position * fv - fees;
    hwm = Math.max(hwm, pnl);
    const drawdown = hwm - pnl;
    maxDrawdown = Math.max(maxDrawdown, drawdown);
    states.push({
      timestamp_ns: Math.round(t * 1e6),
      pnl: Number(pnl.toFixed(4)),
      drawdown: Number(drawdown.toFixed(4)),
      fair_value: Number(fv.toPrecision(7)),
    });
  }

  const pnl = states[states.length - 1].pnl;
  const attempts = Array.from(hours.values()).reduce((sum, h) => sum + h.submits, 0);
  const rejects = Array.from(hours.values()).reduce((sum, h) => sum + h.rejects, 0);
  const cancels = Array.from(hours.values()).reduce((sum, h) => sum + h.cancels, 0);
  const summary = {
    pnl,
    closed_usd: Number((volume / 2).toFixed(2)),
    ...(spec.gasPerFill ? { gas_quote: Number(gas.toFixed(4)), pnl_after_gas: Number((pnl - gas).toFixed(4)) } : {}),
    instr_stats: {
      [spec.instrument]: {
        ending_position: Number(position.toPrecision(6)),
        num_fills: fills.length,
        volume: Number(volume.toFixed(2)),
        pass_volume: Number(passVolume.toFixed(2)),
        aggr_volume: Number((volume - passVolume).toFixed(2)),
        num_submit_attempts: attempts,
        num_submit_rejects: rejects,
        num_submit_successes: attempts - rejects,
        num_cancel_attempts: cancels,
        num_cancel_rejects: Math.round(cancels * 0.002),
        num_cancel_successes: cancels - Math.round(cancels * 0.002),
        min_position: Number(minPos.toPrecision(6)),
        max_position: Number(maxPos.toPrecision(6)),
        ending_mark_price: Number(fv.toPrecision(7)),
      },
    },
  };
  // A short trend for the list, one point per 40 states.
  const trend = states.filter((_, i) => i % 40 === 0 || i === states.length - 1).map(s => s.pnl);
  return {
    head: {
      id: `${run.id}--${spec.name}`,
      run_id: run.id,
      name: spec.name,
      strategy: spec.strategy,
      instruments: [spec.instrument],
      start_ns: start * 1e6,
      end_ns: end * 1e6,
      summary,
      max_drawdown: Number(maxDrawdown.toFixed(4)),
      pnl_trend: trend,
    },
    // spread − adverse − fees + inventory = pnl. Inventory is the rest: what
    // holding the position through the price's moves made or lost.
    breakdown: {
      spread: Number(spread.toFixed(4)),
      adverse: Number(adverseTotal.toFixed(4)),
      fees: Number(fees.toFixed(4)),
      inventory: Number((pnl - spread + adverseTotal + fees).toFixed(4)),
    },
    states,
    // The states CSV has one row per strategy state: about one a second.
    states_total: Math.round((end - start) / 1000),
    fills,
    activity: Array.from(hours.values()).sort((a, b) => a.timestamp_ns - b.timestamp_ns),
    reject_reasons: Array.from(reasons, ([reason, count]) => ({ reason, count })).sort((a, b) => b.count - a.count),
  };
}

/** The same strategy, run for real over the same days: the sim's path with what the sim did not see. */
function liveRun(sim, strategyId, seed) {
  const rand = random(seed);
  let slip = 0;
  const points = sim.states.map((s, i) => {
    slip += normal(rand) * 0.9 - (i > sim.states.length * 0.6 ? 0.18 : 0.05);
    return { timestamp_ns: s.timestamp_ns, pnl: Number((s.pnl * 0.82 + slip).toFixed(4)) };
  });
  return { strategy_id: strategyId, points, fills: Math.round(sim.fills.length * 0.87) };
}

const MON = { instrument: "HYPERLIQUID.MONUSDCP", price: 0.0412, vol: 0.06, size: 9000, maxPos: 60000, makerFeeBps: 0.3, takerFeeBps: 3.5, adverseBps: 1.1, trend: 0.9 };
const BTC = { instrument: "HYPERLIQUID.BTCUSDCP", price: 97250, vol: 0.025, size: 0.02, maxPos: 0.2, makerFeeBps: 0.3, takerFeeBps: 3.5, adverseBps: 0.9, trend: -0.7 };
const KURU = { instrument: "KURU2.MONUSDC", price: 0.0412, vol: 0.06, size: 4000, maxPos: 40000, makerFeeBps: 0, takerFeeBps: 2, adverseBps: 1.4, trend: 0.8 };

function runs(nowMs) {
  const today = Math.floor(nowMs / DAY_MS) * DAY_MS;
  return [
    {
      id: "mon-spread-sweep",
      spec: "specs/mon_spread_sweep.toml",
      createdMs: nowMs - 2 * HOUR_MS - 14 * 60_000,
      startMs: today - 8 * DAY_MS,
      endMs: today - DAY_MS,
      cases: [
        { ...MON, name: "tight", strategy: "demo-quoter-2", halfSpreadBps: 2.2, fillRate: 0.55, passive: 0.9, skew: 0.4, rejectRate: 0.004 },
        { ...MON, name: "wide", strategy: "demo-quoter-2", halfSpreadBps: 4.5, fillRate: 0.3, passive: 0.97, skew: 0.6, rejectRate: 0.002, live: "Strategy:demo-quoter-2" },
        { ...MON, name: "skewed", strategy: "demo-quoter-2", halfSpreadBps: 3, fillRate: 0.42, passive: 0.86, skew: -0.6, rejectRate: 0.012 },
      ],
    },
    {
      id: "btc-lead-check",
      spec: "specs/btc_lead.toml",
      createdMs: nowMs - 26 * HOUR_MS,
      startMs: today - 4 * DAY_MS,
      endMs: today - 2 * DAY_MS,
      cases: [
        { ...BTC, name: "lead-200ms", strategy: "demo-aggressor-1", halfSpreadBps: 1.4, fillRate: 0.22, passive: 0.15, skew: 0, rejectRate: 0.006 },
        { ...BTC, name: "lead-500ms", strategy: "demo-aggressor-1", halfSpreadBps: 1.4, fillRate: 0.18, passive: 0.12, skew: 0, rejectRate: 0.006, adverseBps: 1.6 },
      ],
    },
    {
      id: "kuru-gas",
      spec: "specs/kuru_gas.toml",
      createdMs: nowMs - 3 * DAY_MS,
      startMs: today - 6 * DAY_MS,
      endMs: today - 3 * DAY_MS,
      cases: [
        { ...KURU, name: "two-levels", strategy: "demo-quoter-1", halfSpreadBps: 6, fillRate: 0.35, passive: 0.95, skew: 0.3, rejectRate: 0.02, gasPerFill: 0.011 },
      ],
    },
  ];
}

let cache = null;

/** Every run and its cases, worked out once per mock process. */
function all() {
  if (cache) return cache;
  const nowMs = Date.now();
  const details = new Map();
  const list = runs(nowMs).map((run, r) => ({
    id: run.id,
    spec: run.spec,
    created_unix_ms: run.createdMs,
    start_ns: run.startMs * 1e6,
    end_ns: run.endMs * 1e6,
    cases: run.cases.map((spec, c) => {
      const sim = simulateCase(spec, run, 1000 * (r + 1) + c);
      const detail = { ...sim.head, states: sim.states, states_total: sim.states_total, breakdown: sim.breakdown, fills: sim.fills, activity: sim.activity, reject_reasons: sim.reject_reasons };
      if (spec.live) detail.live = liveRun(sim, spec.live, 77 + c);
      details.set(sim.head.id, detail);
      return { ...sim.head, has_live: Boolean(spec.live) };
    }),
  }));
  cache = { list: { root: "./simulations (synthetic)", runs: list }, details };
  return cache;
}

export function simulationList() {
  return all().list;
}

export function simulationDetail(id) {
  return all().details.get(id) ?? null;
}
