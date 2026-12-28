// Strategy PnL and markout charts: pure SVG rendering from the history the
// server keeps (`/strategy-history`) plus the live statuses since. The glue
// that loads history and handles hover is in viewer.js.

const CHART_HEIGHT = 200;
const CHART_MARGIN = { top: 10, right: 16, bottom: 24, left: 64 };
/// Time-axis steps to choose from, so ticks land on round clock times.
const CHART_TIME_STEPS_MS = [1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440]
  .map(minutes => minutes * 60 * 1000);

function markoutHorizonLabel(seconds) {
  return Number(seconds) === 0 ? "fill" : `${seconds}s`;
}

/// One `{t, v}` per point, `t` in ms; `v` is null where the value is unknown,
/// which breaks the line rather than joining across the gap.
function chartValues(points, valueOf) {
  return points.map(point => {
    const value = valueOf(point);
    return { t: Number(point.timestamp_ns) / 1e6, v: Number.isFinite(value) ? value : null };
  });
}

/// At most two values per bucket (its lowest and highest, in time order), so
/// a day of 5s points draws as fast as an hour's without hiding a spike.
function downsampleMinMax(values, buckets) {
  if (values.length <= buckets * 2) return values;
  const out = [];
  const size = values.length / buckets;
  for (let bucket = 0; bucket < buckets; bucket += 1) {
    const slice = values.slice(Math.floor(bucket * size), Math.floor((bucket + 1) * size));
    const known = slice.filter(value => value.v != null);
    if (known.length === 0) {
      if (slice.length > 0) out.push(slice[0]);
      continue;
    }
    let low = known[0];
    let high = known[0];
    for (const value of known) {
      if (value.v < low.v) low = value;
      if (value.v > high.v) high = value;
    }
    if (low === high) out.push(low);
    else out.push(...(low.t <= high.t ? [low, high] : [high, low]));
  }
  // Always end on the newest value, so the line reaches "now".
  const last = values[values.length - 1];
  if (out[out.length - 1] !== last) out.push(last);
  return out;
}

/// Round tick values covering `[min, max]`, about `count` of them.
function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [];
  if (min === max) {
    const pad = Math.abs(min) > 0 ? Math.abs(min) * 0.1 : 1;
    min -= pad;
    max += pad;
  }
  const raw = (max - min) / Math.max(1, count);
  const magnitude = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map(factor => factor * magnitude).find(candidate => candidate >= raw);
  const ticks = [];
  for (let value = Math.floor(min / step) * step; value <= max + step * 1e-9; value += step) {
    ticks.push(Math.abs(value) < step * 1e-9 ? 0 : value);
  }
  if (ticks[ticks.length - 1] < max) ticks.push(ticks[ticks.length - 1] + step);
  return ticks;
}

function timeTicks(t0, t1, maxTicks = 8) {
  const step = CHART_TIME_STEPS_MS.find(candidate => (t1 - t0) / candidate <= maxTicks)
    ?? CHART_TIME_STEPS_MS[CHART_TIME_STEPS_MS.length - 1];
  // Align to local clock times: offset by the zone so 10:00 lands on a tick.
  const offset = new Date(t0).getTimezoneOffset() * 60 * 1000;
  const ticks = [];
  for (let t = Math.ceil((t0 - offset) / step) * step + offset; t <= t1; t += step) ticks.push(t);
  return ticks;
}

function formatChartTime(ms) {
  const date = new Date(ms);
  const pad = value => String(value).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function formatChartValue(value) {
  if (!Number.isFinite(value)) return "";
  const digits = Math.abs(value) >= 100 ? 0 : 2;
  return value.toFixed(digits);
}

/// Enough decimals to print each tick exactly; every tick is a multiple of the step.
function formatChartTick(value, step) {
  let digits = 0;
  while (digits < 6) {
    const scaled = step * 10 ** digits;
    const rounded = Math.round(scaled);
    if (rounded !== 0 && Math.abs(scaled - rounded) < 1e-6) break;
    digits += 1;
  }
  return (Math.abs(value) < step / 2 ? 0 : value).toFixed(digits);
}

/// The plot's scales, kept on the SVG so hover can map a pointer back to time.
function chartScales(width, xDomain, yDomain) {
  const [t0, t1] = xDomain;
  const [y0, y1] = yDomain;
  const left = CHART_MARGIN.left;
  const right = width - CHART_MARGIN.right;
  const top = CHART_MARGIN.top;
  const bottom = CHART_HEIGHT - CHART_MARGIN.bottom;
  return {
    left, right, top, bottom,
    x: t => left + (t1 === t0 ? 0 : ((t - t0) / (t1 - t0)) * (right - left)),
    y: v => bottom - (y1 === y0 ? 0 : ((v - y0) / (y1 - y0)) * (bottom - top)),
  };
}

function linePath(values, scales) {
  let path = "";
  let drawing = false;
  for (const value of values) {
    if (value.v == null) {
      drawing = false;
      continue;
    }
    const x = scales.x(value.t).toFixed(1);
    const y = scales.y(value.v).toFixed(1);
    path += `${drawing ? "L" : "M"}${x},${y}`;
    drawing = true;
  }
  return path;
}

/// One line chart. `series` is `[{ key, className, values }]`, drawn in
/// order; every series shares the x domain so the two charts line up.
function renderLineChartSvg({ width, xDomain, chart, series, ariaLabel }) {
  // A loop, not `Math.min(...values)`: every value as a call argument
  // throws once there are more than an engine allows (~125k in V8).
  let low = 0;
  let high = 0;
  for (const line of series) {
    for (const value of line.values) {
      if (value.v == null) continue;
      if (value.v < low) low = value.v;
      if (value.v > high) high = value.v;
    }
  }
  const yTicks = niceTicks(low, high);
  const yDomain = [yTicks[0] ?? -1, yTicks[yTicks.length - 1] ?? 1];
  const scales = chartScales(width, xDomain, yDomain);
  const buckets = Math.max(50, Math.floor(scales.right - scales.left));
  const grid = yTicks.map(tick => {
    const y = scales.y(tick).toFixed(1);
    return `<line class="chart-grid${tick === 0 ? " chart-zero" : ""}" x1="${scales.left}" x2="${scales.right}" y1="${y}" y2="${y}"></line>
      <text class="chart-tick" x="${scales.left - 8}" y="${y}" text-anchor="end" dominant-baseline="middle">${formatChartTick(tick, yTicks[1] - yTicks[0])}</text>`;
  }).join("");
  const xAxis = timeTicks(...xDomain).map(tick => {
    const x = scales.x(tick).toFixed(1);
    return `<text class="chart-tick" x="${x}" y="${scales.bottom + 16}" text-anchor="middle">${formatChartTime(tick)}</text>`;
  }).join("");
  const lines = series.map(line =>
    `<path class="chart-line ${line.className}" d="${linePath(downsampleMinMax(line.values, buckets), scales)}"></path>`,
  ).join("");
  return `<svg class="chart-svg" data-chart="${chart}" width="${width}" height="${CHART_HEIGHT}" viewBox="0 0 ${width} ${CHART_HEIGHT}" role="img" aria-label="${ariaLabel}"
      data-left="${scales.left}" data-right="${scales.right}" data-t0="${xDomain[0]}" data-t1="${xDomain[1]}"
      data-y0="${yDomain[0]}" data-y1="${yDomain[1]}">
    ${grid}${xAxis}${lines}
    <g class="chart-hover"></g>
    <rect class="chart-hit" x="${scales.left}" y="${scales.top}" width="${Math.max(0, scales.right - scales.left)}" height="${scales.bottom - scales.top}"></rect>
  </svg>`;
}

/// The index of the point nearest `t` (ms) in time order, or -1.
function nearestPointIndex(points, t) {
  if (points.length === 0) return -1;
  let low = 0;
  let high = points.length - 1;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (Number(points[mid].timestamp_ns) / 1e6 < t) low = mid + 1;
    else high = mid;
  }
  if (low > 0) {
    const before = Number(points[low - 1].timestamp_ns) / 1e6;
    const after = Number(points[low].timestamp_ns) / 1e6;
    if (t - before < after - t) return low - 1;
  }
  return low;
}

/// The crosshair and dots for one chart at point `t`, `values` per series.
function renderChartHover(svg, t, values) {
  const left = Number(svg.dataset.left);
  const right = Number(svg.dataset.right);
  const scales = chartScales(
    Number(svg.getAttribute("width")),
    [Number(svg.dataset.t0), Number(svg.dataset.t1)],
    [Number(svg.dataset.y0), Number(svg.dataset.y1)],
  );
  const x = Math.min(right, Math.max(left, scales.x(t))).toFixed(1);
  const dots = values
    .filter(value => value.v != null)
    .map(value => `<circle class="chart-dot ${value.className}" cx="${x}" cy="${scales.y(value.v).toFixed(1)}" r="4"></circle>`)
    .join("");
  return `<line class="chart-crosshair" x1="${x}" x2="${x}" y1="${scales.top}" y2="${scales.bottom}"></line>${dots}`;
}

// ============================================================================
// Market BBO + Fair Value + Resting Order Lifetime History & Canvas Renderer
// (100% browser-side from existing /events snapshots; 0 extra wire bytes)
// ============================================================================
const MAX_MARKET_HISTORY_MS = 30 * 60 * 1000;

class MarketChartHistory {
  constructor() {
    // instrument -> { samples: [{ t, bid, ask, fvs }], orders: Map<strategyId, { active: Map<id, rec>, history: rec[] }> }
    this.byInstrument = new Map();
  }

  ensure(instrument) {
    let entry = this.byInstrument.get(instrument);
    if (!entry) {
      entry = { samples: [], orders: new Map(), fills: new Map(), tickSize: null };
      this.byInstrument.set(instrument, entry);
    }
    return entry;
  }

  updateTickSize(entry, book) {
    const prices = [];
    for (const lvl of book.asks || []) {
      const p = Number(lvl.price);
      if (Number.isFinite(p)) prices.push(p);
    }
    for (const lvl of book.bids || []) {
      const p = Number(lvl.price);
      if (Number.isFinite(p)) prices.push(p);
    }
    if (prices.length < 2) return;
    prices.sort((a, b) => a - b);
    let minDiff = entry.tickSize || Infinity;
    for (let i = 1; i < prices.length; i++) {
      const diff = Number((prices[i] - prices[i - 1]).toPrecision(8));
      if (diff > 0 && diff < minDiff) minDiff = diff;
    }
    if (Number.isFinite(minDiff) && minDiff > 0) {
      entry.tickSize = minDiff;
    }
  }

  recordSnapshot(nowMs, books, strategies, helpers) {
    const { canonicalInstrument, strategyTelemetryStatus, finiteOrNull } = helpers;
    const cutoff = nowMs - MAX_MARKET_HISTORY_MS;

    // Gather per-instrument fair values, active orders, and recently filled orders from online strategies
    const fvByInst = new Map();       // inst -> { [strategyId]: number | null }
    const activeByInst = new Map();   // inst -> Map<strategyId, Map<orderId, order>>
    const filledByInst = new Map();   // inst -> Map<strategyId, Map<orderId, order>>
    const stratMeta = new Map();      // strategyId -> { timestampNs }
    const stale = new Set();          // strategies whose status is late

    for (const strategy of strategies.values()) {
      const sId = strategy.strategy_id;
      const { label } = strategyTelemetryStatus(strategy);
      if (label === "Stale") stale.add(sId);
      if (label !== "Online") continue;
      stratMeta.set(sId, { timestampNs: Number(strategy.timestamp_ns) });
      // A restarted strategy reuses order IDs, so the session is part of the key.
      const orderKey = order => `${strategy.session_id}|${order.internal_order_id}`;

      for (const actor of strategy.actors || []) {
        const inst = canonicalInstrument(actor.instrument);
        if (!inst) continue;
        let fvs = fvByInst.get(inst);
        if (!fvs) { fvs = {}; fvByInst.set(inst, fvs); }
        const val = actor.fair_value_is_valid ? finiteOrNull(actor.fair_value_number) : null;
        if (!(sId in fvs) || val !== null) fvs[sId] = val;
      }

      for (const order of strategy.active_orders || []) {
        const inst = canonicalInstrument(order.instrument);
        const price = finiteOrNull(order.price);
        if (!inst || price === null) continue;
        let byStrat = activeByInst.get(inst);
        if (!byStrat) { byStrat = new Map(); activeByInst.set(inst, byStrat); }
        let map = byStrat.get(sId);
        if (!map) { map = new Map(); byStrat.set(sId, map); }
        map.set(orderKey(order), order);
      }

      for (const order of strategy.recently_filled_orders || []) {
        const inst = canonicalInstrument(order.instrument);
        const price = finiteOrNull(order.price);
        if (!inst || price === null) continue;
        let byStrat = filledByInst.get(inst);
        if (!byStrat) { byStrat = new Map(); filledByInst.set(inst, byStrat); }
        let map = byStrat.get(sId);
        if (!map) { map = new Map(); byStrat.set(sId, map); }
        map.set(orderKey(order), order);
      }
    }

    for (const [instrument, book] of books.entries()) {
      const inst = canonicalInstrument(instrument);
      const entry = this.ensure(inst);
      this.updateTickSize(entry, book);
      const bid = book.valid === false ? null : finiteOrNull(book.bids?.[0]?.price);
      const ask = book.valid === false ? null : finiteOrNull(book.asks?.[0]?.price);
      const fvs = fvByInst.get(inst) || {};
      entry.samples.push({ t: nowMs, bid, ask, fvs });
      while (entry.samples.length > 0 && entry.samples[0].t < cutoff) {
        entry.samples.shift();
      }

      // Update resting order lifetimes and fill events per strategy
      const stratIds = new Set([
        ...entry.orders.keys(),
        ...entry.fills.keys(),
        ...(activeByInst.get(inst)?.keys() || []),
        ...(filledByInst.get(inst)?.keys() || []),
      ]);
      for (const sId of stratIds) {
        // A late status says nothing about the orders, so they stay as they are.
        if (stale.has(sId)) continue;
        let store = entry.orders.get(sId);
        if (!store) {
          store = { active: new Map(), history: [] };
          entry.orders.set(sId, store);
        }
        let fillStore = entry.fills.get(sId);
        if (!fillStore) {
          fillStore = { seenFilledQty: new Map(), events: [] };
          entry.fills.set(sId, fillStore);
        }
        const liveMap = activeByInst.get(inst)?.get(sId) || new Map();
        const filledMap = filledByInst.get(inst)?.get(sId) || new Map();
        const stratTsNs = stratMeta.get(sId)?.timestampNs;

        const recordOrderFill = (oId, order) => {
          const filledQty = Number(order.filled_quantity ?? 0);
          if (!Number.isFinite(filledQty) || filledQty <= 0) return;
          const prevQty = fillStore.seenFilledQty.get(oId) || 0;
          if (filledQty <= prevQty + 1e-12) return;
          fillStore.seenFilledQty.set(oId, filledQty);
          const sideNorm = String(order.side || "").toLowerCase().startsWith("b") ? "buy" : "sell";
          const price = Number(order.price);
          if (!Number.isFinite(price)) return;
          const updatedNs = Number(order.updated_timestamp);
          let fillTimeMs = nowMs;
          if (Number.isFinite(stratTsNs) && Number.isFinite(updatedNs) && updatedNs > 0 && stratTsNs >= updatedNs) {
            const ageMs = (stratTsNs - updatedNs) / 1e6;
            if (ageMs >= 0 && ageMs < MAX_MARKET_HISTORY_MS) fillTimeMs = nowMs - ageMs;
          }
          fillStore.events.push({ t: fillTimeMs, side: sideNorm, price, qty: filledQty - prevQty, orderId: oId });
        };

        for (const [oId, order] of liveMap.entries()) recordOrderFill(oId, order);
        for (const [oId, order] of filledMap.entries()) recordOrderFill(oId, order);
        for (const oId of Array.from(fillStore.seenFilledQty.keys())) {
          if (!liveMap.has(oId) && !filledMap.has(oId)) fillStore.seenFilledQty.delete(oId);
        }
        while (fillStore.events.length > 0 && fillStore.events[0].t < cutoff) {
          fillStore.events.shift();
        }

        for (const [oId, rec] of Array.from(store.active.entries())) {
          if (!liveMap.has(oId)) {
            rec.endMs = nowMs;
            rec.outcome = (filledMap.has(oId) || rec.filledQty > 0) ? "filled" : "canceled";
            store.active.delete(oId);
          }
        }
        for (const [oId, order] of liveMap.entries()) {
          const sideNorm = String(order.side || "").toLowerCase().startsWith("b") ? "buy" : "sell";
          const price = Number(order.price);
          const qty = Number(order.remaining_quantity ?? order.quantity ?? 0);
          const filledQty = Number(order.filled_quantity ?? 0);
          const existing = store.active.get(oId);
          if (existing) {
            existing.price = price;
            existing.qty = qty;
            existing.filledQty = filledQty;
          } else {
            // Use created_timestamp if recent & reasonable, else nowMs
            const createdMs = Number(order.created_timestamp) > 1e15
              ? Number(order.created_timestamp) / 1e6
              : Number(order.created_timestamp) > 1e12
                ? Number(order.created_timestamp)
                : nowMs;
            const startMs = Number.isFinite(createdMs) && createdMs <= nowMs && createdMs >= cutoff
              ? createdMs
              : nowMs;
            const rec = { id: oId, side: sideNorm, price, qty, filledQty, startMs, endMs: null, outcome: "active" };
            store.active.set(oId, rec);
            store.history.push(rec);
          }
        }
        while (store.history.length > 0 && store.history[0].endMs != null && store.history[0].endMs < cutoff) {
          store.history.shift();
        }
      }
    }
  }
}

function buildLadderRowMapper(bookTableEl, canvasWrapEl) {
  if (!bookTableEl || !canvasWrapEl) return null;
  const wrapRect = canvasWrapEl.getBoundingClientRect();
  const rowEls = bookTableEl.querySelectorAll("tbody tr[data-price]");
  const anchors = [];
  for (const el of rowEls) {
    const px = Number(el.dataset.price);
    if (!Number.isFinite(px)) continue;
    const r = el.getBoundingClientRect();
    if (r.height <= 0) continue;
    anchors.push({
      px,
      y: (r.top + r.height / 2) - wrapRect.top,
      topY: r.top - wrapRect.top,
      bottomY: r.bottom - wrapRect.top,
    });
  }
  if (anchors.length < 2) return null;
  anchors.sort((a, b) => b.px - a.px);
  const top = anchors[0];
  const bot = anchors[anchors.length - 1];
  const avgPxPerPixel = (top.px - bot.px) / Math.max(1, bot.y - top.y);
  const yOf = price => {
    if (price >= top.px) return top.y - (price - top.px) / Math.max(1e-12, avgPxPerPixel);
    if (price <= bot.px) return bot.y + (bot.px - price) / Math.max(1e-12, avgPxPerPixel);
    for (let i = 0; i < anchors.length - 1; i++) {
      const a = anchors[i];
      const b = anchors[i + 1];
      if (price <= a.px && price >= b.px) {
        const denom = a.px - b.px;
        return denom <= 0 ? a.y : a.y + ((a.px - price) / denom) * (b.y - a.y);
      }
    }
    return bot.y;
  };
  const spreadEl = bookTableEl.querySelector("tr.spread-row");
  const spreadBand = spreadEl
    ? { top: spreadEl.getBoundingClientRect().top - wrapRect.top, height: spreadEl.getBoundingClientRect().height }
    : null;
  return { yOf, anchors, spreadBand, plotTop: Math.max(0, top.topY), plotBottom: bot.bottomY };
}

function marketPriceTicks(yMin, yMax, tickSize, plotH) {
  const rawSpan = Math.max(yMax - yMin, 1e-12);
  let gridStep;
  let labelEvery = 1;
  if (tickSize && Number.isFinite(tickSize) && tickSize > 0) {
    const pxPerTick = (tickSize / rawSpan) * plotH;
    // Draw a gridline for every single market tick unless ticks are < 3px apart
    const minGridMult = pxPerTick >= 3 ? 1 : Math.ceil(3 / Math.max(pxPerTick, 1e-9));
    gridStep = Number((minGridMult * tickSize).toPrecision(10));
    const pxPerGrid = (gridStep / rawSpan) * plotH;
    // Label every tick when >= 13px tall; otherwise label every Nth gridline cleanly
    if (pxPerGrid < 13) {
      const needed = Math.ceil(13 / Math.max(pxPerGrid, 1e-9));
      labelEvery = [2, 5, 10, 20, 25, 50, 100].find(n => n >= needed) ?? needed;
    }
  } else {
    const raw = rawSpan / Math.max(1, Math.floor(plotH / 32));
    const mag = 10 ** Math.floor(Math.log10(raw));
    const mult = [1, 2, 2.5, 5, 10].find(f => f * mag >= raw) ?? 10;
    gridStep = Number((mult * mag).toPrecision(10));
  }
  const firstIdx = Math.ceil(yMin / gridStep - 1e-9);
  const lastIdx = Math.floor(yMax / gridStep + 1e-9);
  const ticks = [];
  for (let idx = firstIdx; idx <= lastIdx; idx++) {
    const value = Number((idx * gridStep).toPrecision(10));
    const showLabel = labelEvery === 1 || (((idx % labelEvery) + labelEvery) % labelEvery === 0);
    ticks.push({ value, showLabel });
  }
  return { gridStep, ticks };
}

function drawMarketCanvas(canvas, tooltipEl, opts) {
  const { entry, stratId, windowMs, nowMs, compact, hover, formatPrice, formatQuantity, domMapper, showOrders = true } = opts;
  if (!canvas || !entry) return;
  const rect = canvas.getBoundingClientRect();
  if (rect.width < 10 || rect.height < 10) return;
  const dpr = window.devicePixelRatio || 1;
  const w = Math.round(rect.width * dpr);
  const h = Math.round(rect.height * dpr);
  if (canvas.width !== w || canvas.height !== h) {
    canvas.width = w;
    canvas.height = h;
  }
  const ctx = canvas.getContext("2d");
  ctx.save();
  ctx.scale(dpr, dpr);

  const width = rect.width;
  const height = rect.height;
  const aligned = Boolean(domMapper);
  const pad = aligned
    ? { top: domMapper.plotTop, right: 0, bottom: 22, left: 6 }
    : compact
      ? { top: 8, right: 64, bottom: 20, left: 8 }
      : { top: 10, right: 68, bottom: 22, left: 10 };
  const plotW = Math.max(10, width - pad.left - pad.right);
  const plotH = aligned
    ? Math.max(10, Math.min(height - pad.bottom, domMapper.plotBottom) - pad.top)
    : Math.max(10, height - pad.top - pad.bottom);

  const cs = getComputedStyle(document.documentElement);
  const colors = {
    bid: cs.getPropertyValue("--bid").trim() || "#60a5fa",
    ask: cs.getPropertyValue("--ask").trim() || "#f87171",
    fv: cs.getPropertyValue("--good").trim() || "#4ade80",
    fill: cs.getPropertyValue("--warn").trim() || "#facc15",
    muted: cs.getPropertyValue("--tertiary").trim() || "#8e8ea3",
    grid: cs.getPropertyValue("--line").trim() || "rgba(255,255,255,0.08)",
    panel: cs.getPropertyValue("--panel").trim() || "#16161a",
    mono: cs.getPropertyValue("--font-mono").trim() || "monospace",
  };

  ctx.clearRect(0, 0, width, height);

  const t1 = nowMs;
  const t0 = nowMs - windowMs;
  const samples = entry.samples;
  let startIdx = 0;
  while (startIdx < samples.length && samples[startIdx].t < t0) startIdx++;
  const visStart = Math.max(0, startIdx - 1);
  const orderStore = stratId ? entry.orders.get(stratId) : null;
  const fillStore = stratId ? entry.fills.get(stratId) : null;

  let yOf;
  let yMin = Infinity;
  let yMax = -Infinity;

  if (aligned) {
    yOf = domMapper.yOf;
  } else {
    for (let i = visStart; i < samples.length; i++) {
      const s = samples[i];
      if (s.bid != null && s.bid < yMin) yMin = s.bid;
      if (s.bid != null && s.bid > yMax) yMax = s.bid;
      if (s.ask != null && s.ask < yMin) yMin = s.ask;
      if (s.ask != null && s.ask > yMax) yMax = s.ask;
      if (stratId && s.fvs[stratId] != null) {
        const fv = s.fvs[stratId];
        if (fv < yMin) yMin = fv;
        if (fv > yMax) yMax = fv;
      }
    }
    if (showOrders && orderStore) {
      for (const o of orderStore.history) {
        if (o.endMs != null && o.endMs < t0) continue;
        if (o.price < yMin) yMin = o.price;
        if (o.price > yMax) yMax = o.price;
      }
    }
    if (fillStore) {
      for (const f of fillStore.events) {
        if (f.t < t0) continue;
        if (f.price < yMin) yMin = f.price;
        if (f.price > yMax) yMax = f.price;
      }
    }
    if (!Number.isFinite(yMin) || !Number.isFinite(yMax)) {
      ctx.font = `11px ${colors.mono}`;
      ctx.fillStyle = colors.muted;
      ctx.fillText("collecting live ticks...", pad.left + 8, pad.top + 20);
      ctx.restore();
      return;
    }
    const minSpan = entry.tickSize ? entry.tickSize * 4 : (Math.abs(yMin) * 1e-4 || 1e-6);
    const span = Math.max(yMax - yMin, minSpan);
    yMin -= span * 0.1;
    yMax += span * 0.1;
    yOf = v => pad.top + ((yMax - v) / (yMax - yMin)) * plotH;
  }

  const xOf = t => pad.left + ((t - t0) / (t1 - t0)) * plotW;

  ctx.strokeStyle = colors.grid;
  ctx.lineWidth = 1;
  ctx.font = `10px ${colors.mono}`;
  ctx.fillStyle = colors.muted;

  if (aligned) {
    // Draw a subtle header divider aligned with the book-table thead border
    const headY = Math.round(pad.top) - 0.5;
    ctx.beginPath();
    ctx.moveTo(0, headY);
    ctx.lineTo(width, headY);
    ctx.stroke();

    if (domMapper.spreadBand) {
      ctx.save();
      ctx.globalAlpha = 0.25;
      ctx.fillStyle = colors.grid;
      ctx.fillRect(pad.left, domMapper.spreadBand.top, plotW, domMapper.spreadBand.height);
      ctx.restore();
    }
    for (const a of domMapper.anchors) {
      // Subtle horizontal gridline at each ladder row's exact price center
      const cy = Math.round(a.y) + 0.5;
      ctx.save();
      ctx.globalAlpha = 0.55;
      ctx.beginPath();
      ctx.moveTo(pad.left, cy);
      ctx.lineTo(pad.left + plotW, cy);
      ctx.stroke();
      ctx.restore();
      // Small tick mark at the right seam pointing straight into the ladder price
      ctx.beginPath();
      ctx.moveTo(pad.left + plotW - 4, cy);
      ctx.lineTo(pad.left + plotW, cy);
      ctx.stroke();
    }
  } else {
    const { ticks } = marketPriceTicks(yMin, yMax, entry.tickSize, plotH);
    for (const tick of ticks) {
      const y = Math.round(yOf(tick.value)) + 0.5;
      if (y < pad.top + 3 || y > pad.top + plotH - 3) continue;
      ctx.save();
      ctx.globalAlpha = tick.showLabel ? 1 : 0.45;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
      ctx.restore();
      if (tick.showLabel) {
        ctx.fillText(formatPrice(tick.value), pad.left + plotW + 5, y + 3);
      }
    }
  }

  const xSteps = compact ? 3 : 4;
  for (let i = 0; i <= xSteps; i++) {
    const t = t0 + ((t1 - t0) * i) / xSteps;
    const x = Math.round(xOf(t)) + 0.5;
    ctx.beginPath();
    ctx.moveTo(x, pad.top);
    ctx.lineTo(x, pad.top + plotH);
    ctx.stroke();
    const label = new Date(t).toTimeString().slice(0, 5);
    const lx = Math.min(width - 34, Math.max(pad.left, x - 14));
    ctx.fillText(label, lx, pad.top + plotH + 14);
  }

  ctx.save();
  ctx.beginPath();
  ctx.rect(pad.left, pad.top, plotW, plotH);
  ctx.clip();

  // Resting order lifetimes + fill dots
  if (showOrders && orderStore) {
    for (const o of orderStore.history) {
      const endT = o.endMs == null ? t1 : o.endMs;
      if (endT < t0) continue;
      const x1 = xOf(Math.max(o.startMs, t0));
      const x2 = xOf(endT);
      const y = yOf(o.price);
      const isActive = o.endMs == null;

      ctx.strokeStyle = o.side === "buy" ? colors.bid : colors.ask;
      ctx.globalAlpha = isActive ? 0.92 : 0.45;
      ctx.lineWidth = isActive ? 2 : 1.5;
      ctx.setLineDash([2, 3]);
      ctx.beginPath();
      ctx.moveTo(x1, y);
      ctx.lineTo(x2, y);
      ctx.stroke();
      ctx.setLineDash([]);

      if (isActive) {
        ctx.globalAlpha = 1;
        ctx.fillStyle = colors.panel;
        ctx.beginPath();
        ctx.arc(aligned ? x2 - 4 : x2 - 2, y, 3, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();
      }
    }
    ctx.globalAlpha = 1;
  }

  function drawStep(accessor, color, lw) {
    ctx.strokeStyle = color;
    ctx.lineWidth = lw;
    ctx.beginPath();
    let started = false;
    let prevY = 0;
    for (let i = visStart; i < samples.length; i++) {
      const s = samples[i];
      const v = accessor(s);
      if (v == null) { started = false; continue; }
      const x = xOf(s.t);
      const y = yOf(v);
      if (!started) { ctx.moveTo(x, y); started = true; }
      else { ctx.lineTo(x, prevY); ctx.lineTo(x, y); }
      prevY = y;
    }
    if (started && samples.length > 0) {
      const last = samples[samples.length - 1];
      if (accessor(last) != null) ctx.lineTo(xOf(t1), prevY);
    }
    ctx.stroke();
  }

  drawStep(s => s.bid, colors.bid, 1.5);
  drawStep(s => s.ask, colors.ask, 1.5);
  if (stratId) drawStep(s => s.fvs[stratId], colors.fv, 1.75);

  // Strategy fills: blue up arrow for buys, red down arrow for sells
  if (fillStore && fillStore.events.length > 0) {
    const r = compact ? 4.5 : 5.5;
    for (const f of fillStore.events) {
      if (f.t < t0 || f.t > t1) continue;
      const x = xOf(f.t);
      const y = yOf(f.price);
      const isBuy = f.side === "buy";
      ctx.fillStyle = isBuy ? colors.bid : colors.ask;
      ctx.strokeStyle = colors.panel;
      ctx.lineWidth = 1.25;
      ctx.beginPath();
      if (isBuy) {
        // Up-pointing triangle anchored at (x, y)
        ctx.moveTo(x, y - r);
        ctx.lineTo(x + r * 0.85, y + r * 0.75);
        ctx.lineTo(x - r * 0.85, y + r * 0.75);
      } else {
        // Down-pointing triangle anchored at (x, y)
        ctx.moveTo(x, y + r);
        ctx.lineTo(x + r * 0.85, y - r * 0.75);
        ctx.lineTo(x - r * 0.85, y - r * 0.75);
      }
      ctx.closePath();
      ctx.fill();
      ctx.stroke();
    }
  }

  if (hover && samples.length > 0) {
    const hoverT = t0 + hover.xFrac * (t1 - t0);
    const hx = xOf(hoverT);
    ctx.strokeStyle = colors.muted;
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(hx, pad.top);
    ctx.lineTo(hx, pad.top + plotH);
    ctx.stroke();
    ctx.setLineDash([]);

    let nearest = samples[visStart];
    let bestDiff = Infinity;
    for (let i = visStart; i < samples.length; i++) {
      const diff = Math.abs(samples[i].t - hoverT);
      if (diff < bestDiff) { bestDiff = diff; nearest = samples[i]; }
    }
    if (nearest && tooltipEl) {
      const lines = [new Date(nearest.t).toTimeString().slice(0, 8)];
      if (nearest.ask != null) lines.push(`Ask: ${formatPrice(nearest.ask)}`);
      if (nearest.bid != null) {
        const spr = nearest.ask != null && nearest.bid > 0
          ? ` (${(((nearest.ask - nearest.bid) / ((nearest.ask + nearest.bid) / 2)) * 10000).toFixed(1)} bps)`
          : "";
        lines.push(`Bid: ${formatPrice(nearest.bid)}${spr}`);
      }
      if (stratId) {
        const fv = nearest.fvs[stratId];
        if (fv != null && nearest.bid != null && nearest.ask != null) {
          const mid = (nearest.bid + nearest.ask) / 2;
          const dMid = mid > 0 ? ((fv - mid) / mid) * 10000 : 0;
          lines.push(`FV : ${formatPrice(fv)} (${dMid >= 0 ? "+" : ""}${dMid.toFixed(1)} bps)`);
        } else {
          lines.push(`FV : ${fv != null ? formatPrice(fv) : "invalid"}`);
        }
      }
      if (showOrders && orderStore) {
        const activeAtT = orderStore.history.filter(
          o => o.startMs <= nearest.t && (o.endMs == null || o.endMs >= nearest.t)
        );
        if (activeAtT.length > 0) {
          lines.push(`Orders: ${activeAtT.map(o => `${o.side[0].toUpperCase()}@${formatPrice(o.price)}`).join(", ")}`);
        }
      }
      if (fillStore && fillStore.events.length > 0) {
        const tolMs = Math.max(1000, windowMs * 0.015);
        const nearFills = fillStore.events.filter(f => Math.abs(f.t - hoverT) <= tolMs);
        if (nearFills.length > 0) {
          lines.push(`Fills: ${nearFills.map(f => `${f.side === "buy" ? "▲" : "▼"}${formatQuantity(f.qty)}@${formatPrice(f.price)}`).join(", ")}`);
        }
      }
      tooltipEl.textContent = lines.join("\n");
      tooltipEl.hidden = false;
    }
  } else if (tooltipEl) {
    tooltipEl.hidden = true;
  }

  ctx.restore();
  ctx.restore();
}

window.MarketChartHistory = MarketChartHistory;
window.buildLadderRowMapper = buildLadderRowMapper;
window.drawMarketCanvas = drawMarketCanvas;
