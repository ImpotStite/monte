// A market over the last minutes: the spread as a shaded band between best
// bid and ask, each strategy's fair value, our orders as lines for as long as
// they rested (ending where they filled, were canceled or moved), and our
// fills as arrows, partial ones hollow. The history is kept in the page, so a
// chart reaches back as far as it goes, up to the window chosen. Our orders
// go further back than the prices, as the log remembers them; a note says so
// where the prices begin. Beside a price grid it uses the grid's rows as its price axis, so a
// line on the chart sits on the row of its price.

import { useEffect, useLayoutEffect, useRef, useState } from "react";
import * as f from "../../lib/format.ts";
import { priceTicks, quoteTags } from "../../lib/priceAxis.ts";
import { timeTicks } from "../../lib/timeTicks.ts";
import { chartStart, firstKnown, type InstrumentHistory, type MarketSample } from "../../lib/marketHistory.ts";
import { lowerBound } from "../../lib/search.ts";

export type ChartLayout =
  | { kind: "aligned"; yOf: (price: number) => number; top: number; bottom: number }
  | { kind: "free" };

interface DrawOptions {
  entry: InstrumentHistory | undefined;
  /** Strategies whose fair values, orders and fills to draw; null for every one. */
  strategies: string[] | null;
  windowMs: number;
  nowMs: number;
  showOrders: boolean;
  layout: ChartLayout;
  format: (price: number) => string;
  hoverX: number | null;
}

/** A stretch shorter than this is drawn without its end mark: over minutes of quotes the marks would hide the prices. */
const END_MARK_PX = 12;

const FV_COLORS = ["--chart-1", "--chart-2", "--chart-3", "--chart-4", "--chart-5"];

// Reading custom properties forces a style pass, so the colours are read
// once per theme, not on every frame: any change to the root's attributes
// (theme, palette, density, the appearance's inline variables) drops them.
let themeVersion = 0;
if (typeof MutationObserver !== "undefined" && typeof document !== "undefined") {
  new MutationObserver(() => { themeVersion += 1; }).observe(document.documentElement, { attributes: true });
}
let cached: { version: number; colors: Record<string, string>; color: (name: string, fallback: string) => string } | null = null;

function themeColors(canvas: HTMLCanvasElement) {
  if (cached && cached.version === themeVersion) return cached;
  const css = getComputedStyle(canvas);
  const memo = new Map<string, string>();
  const color = (name: string, fallback: string) => {
    let value = memo.get(name);
    if (value == null) { value = css.getPropertyValue(name).trim() || fallback; memo.set(name, value); }
    return value;
  };
  const colors = {
    bid: color("--color-bid", "#79aaff"),
    ask: color("--color-ask", "#ffa86b"),
    grid: color("--color-divider", "rgba(255,255,255,0.07)"),
    muted: color("--color-text-subtle", "#888"),
    panel: color("--color-surface-sunken", "#111"),
    surface: color("--color-surface", "#1a1a1a"),
    text: color("--color-text", "#eee"),
    font: color("--font-sans", "system-ui, sans-serif"),
  };
  cached = { version: themeVersion, colors, color };
  return cached;
}

/** Draws the chart; returns what the hovered moment shows, as lines of text. */
function draw(canvas: HTMLCanvasElement, width: number, height: number, o: DrawOptions): string[] | null {
  const ratio = window.devicePixelRatio || 1;
  if (canvas.width !== Math.round(width * ratio) || canvas.height !== Math.round(height * ratio)) {
    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(height * ratio);
  }
  const ctx = canvas.getContext("2d");
  if (!ctx) return null;
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  ctx.clearRect(0, 0, width, height);
  const { colors, color } = themeColors(canvas);
  // The app's own face at 11px, like every other small label; not a code font.
  ctx.font = `11px ${colors.font}`;

  const { entry, windowMs, nowMs } = o;
  const t1 = nowMs;
  const t0 = chartStart(firstKnown(entry, o.strategies), nowMs, windowMs);
  const aligned = o.layout.kind === "aligned";
  const pad = aligned
    ? { top: o.layout.kind === "aligned" ? o.layout.top : 0, right: 0, bottom: 0, left: 4 }
    : { top: 8, right: 64, bottom: 18, left: 8 };
  const plotW = Math.max(10, width - pad.left - pad.right);
  const plotH = aligned && o.layout.kind === "aligned"
    ? Math.max(10, o.layout.bottom - o.layout.top)
    : Math.max(10, height - pad.top - pad.bottom);
  const wanted = (strategy: string) => o.strategies == null || o.strategies.includes(strategy);

  const samples = entry?.samples ?? [];
  const start = lowerBound(samples, t0);
  const from = Math.max(0, start - 1);
  const spans = o.showOrders ? (entry?.spans ?? []).filter(s => wanted(s.strategy) && (s.end ?? t1) >= t0) : [];
  const fills = (entry?.fills ?? []).filter(fill => wanted(fill.strategy) && fill.t >= t0 && fill.t <= t1);
  const fvKeys = new Set<string>();
  for (let i = from; i < samples.length; i++) for (const key of Object.keys(samples[i].fvs)) if (wanted(key)) fvKeys.add(key);
  // One fair value is grey: the palette's first colours sit too near bid blue and ask orange.
  const fvColor = new Map(Array.from(fvKeys).sort().map((key, i, all) => [key, all.length === 1
    ? color("--chart-neutral", "#9ca3af")
    : color(FV_COLORS[i % FV_COLORS.length], "#a78bfa")]));

  let tags: ReturnType<typeof quoteTags> = [];
  let yOf: (price: number) => number;
  if (o.layout.kind === "aligned") {
    yOf = o.layout.yOf;
  } else {
    let min = Infinity;
    let max = -Infinity;
    const take = (v: number | null | undefined) => {
      if (v == null || !Number.isFinite(v)) return;
      if (v < min) min = v;
      if (v > max) max = v;
    };
    for (let i = from; i < samples.length; i++) {
      take(samples[i].bid);
      take(samples[i].ask);
      for (const key of fvKeys) take(samples[i].fvs[key]);
    }
    for (const span of spans) take(span.price);
    for (const fill of fills) take(fill.price);
    if (!Number.isFinite(min)) {
      ctx.fillStyle = colors.muted;
      ctx.fillText("Collecting prices: the chart fills in as the page stays open", pad.left + 4, pad.top + 16);
      return null;
    }
    const span = Math.max(max - min, entry?.tick ? entry.tick * 4 : Math.abs(min) * 1e-4 || 1e-6);
    const center = (max + min) / 2;
    const lo = center - span * 0.6;
    const hi = center + span * 0.6;
    yOf = v => pad.top + ((hi - v) / (hi - lo)) * plotH;
    ctx.strokeStyle = colors.grid;
    ctx.lineWidth = 1;
    const last = samples[samples.length - 1];
    if (last) tags = quoteTags(last.ask, last.bid, yOf, pad.top, pad.top + plotH);
    for (const tick of priceTicks(lo, hi, entry?.tick ?? null, plotH)) {
      const y = Math.round(yOf(tick)) + 0.5;
      if (y < pad.top + 3 || y > pad.top + plotH - 3) continue;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
      if (!tags.some(tag => Math.abs(tag.y - y) < 16)) {
        ctx.fillStyle = colors.muted;
        ctx.fillText(o.format(tick), pad.left + plotW + 6, y + 3);
      }
    }
  }
  const xOf = (t: number) => pad.left + ((t - t0) / (t1 - t0)) * plotW;

  // Prices are known from the first sample on; what our orders did, before it.
  const firstT = samples.length ? samples[0].t : t1;
  const earlier = firstT > t0 && (spans.some(span => span.start < firstT) || fills.some(fill => fill.t < firstT));
  if (firstT > t0) {
    const boundary = Math.min(pad.left + plotW, xOf(firstT));
    const w = boundary - pad.left;
    if (!earlier) {
      const note = "Prices start when the page opens";
      const nw = ctx.measureText(note).width;
      ctx.fillStyle = colors.muted;
      if (w > nw + 24) ctx.fillText(note, pad.left + (w - nw) / 2, pad.top + plotH / 2);
    }
    if (earlier && w > 8) {
      ctx.strokeStyle = colors.muted;
      ctx.globalAlpha = 0.5;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(Math.round(boundary) + 0.5, pad.top);
      ctx.lineTo(Math.round(boundary) + 0.5, pad.top + plotH);
      ctx.stroke();
      ctx.globalAlpha = 1;
    }
  }

  // Time: round clock times (UTC, like the rest of the app), along the top in
  // a grid's header and along the bottom otherwise; "now" at the right edge.
  ctx.strokeStyle = colors.grid;
  ctx.lineWidth = 1;
  const time = timeTicks(t0, t1, width < 320 ? 2 : Math.max(3, Math.floor(plotW / 90)));
  const labelY = aligned ? pad.top - 8 : pad.top + plotH + 13;
  const nowLabel = "now";
  const nowW = ctx.measureText(nowLabel).width;
  ctx.fillStyle = colors.muted;
  ctx.fillText(nowLabel, pad.left + plotW - nowW - 2, labelY);
  for (const t of time.ticks) {
    const x = Math.round(xOf(t)) + 0.5;
    ctx.beginPath();
    ctx.moveTo(x, pad.top);
    ctx.lineTo(x, pad.top + plotH);
    ctx.stroke();
    const label = time.format(t);
    const lw = ctx.measureText(label).width;
    const lx = x - lw / 2;
    if (lx < pad.left || lx + lw > pad.left + plotW - nowW - 8) continue;
    ctx.fillText(label, lx, labelY);
  }

  ctx.save();
  ctx.beginPath();
  ctx.rect(pad.left, pad.top, plotW, plotH);
  ctx.clip();

  for (const span of spans) {
    const end = span.end ?? t1;
    const x1 = xOf(Math.max(span.start, t0));
    const x2 = xOf(end);
    const y = Math.round(yOf(span.price)) + 0.5;
    const open = span.end == null;
    const sideColor = span.side === "buy" ? colors.bid : colors.ask;
    ctx.strokeStyle = sideColor;
    ctx.globalAlpha = open ? 0.9 : 0.4;
    ctx.lineWidth = open ? 3 : 2;
    ctx.lineCap = "round";
    ctx.beginPath();
    ctx.moveTo(x1 + 1, y);
    ctx.lineTo(Math.max(x1 + 1, x2 - 1), y);
    ctx.stroke();
    ctx.lineCap = "butt";
    if (open) {
      // Still resting: a dot at "now" with a soft halo.
      ctx.globalAlpha = 0.25;
      ctx.fillStyle = sideColor;
      ctx.beginPath();
      ctx.arc(x2 - 4, y, 6, 0, Math.PI * 2);
      ctx.fill();
      ctx.globalAlpha = 1;
      ctx.beginPath();
      ctx.arc(x2 - 4, y, 3, 0, Math.PI * 2);
      ctx.fill();
    } else if ((span.outcome === "canceled" || span.outcome === "moved") && x2 - x1 >= END_MARK_PX) {
      ctx.lineWidth = 1.5;
      // A short upright bar where it left without filling.
      ctx.beginPath();
      ctx.moveTo(x2, y - 3);
      ctx.lineTo(x2, y + 3);
      ctx.stroke();
    }
  }
  ctx.globalAlpha = 1;

  const step = (value: (s: MarketSample) => number | null | undefined, stroke: string, width: number, dash?: number[]) => {
    ctx.strokeStyle = stroke;
    ctx.lineWidth = width;
    ctx.setLineDash(dash ?? []);
    ctx.beginPath();
    let started = false;
    let lastY = 0;
    for (let i = from; i < samples.length; i++) {
      const v = value(samples[i]);
      if (v == null || !Number.isFinite(v)) {
        // The value held until this moment, then nothing is known.
        if (started) ctx.lineTo(xOf(samples[i].t), lastY);
        started = false;
        continue;
      }
      const x = xOf(samples[i].t);
      const y = yOf(v);
      if (!started) ctx.moveTo(x, y);
      else {
        ctx.lineTo(x, lastY);
        ctx.lineTo(x, y);
      }
      started = true;
      lastY = y;
    }
    const last = samples[samples.length - 1];
    if (started && last && value(last) != null) ctx.lineTo(xOf(t1), lastY);
    ctx.stroke();
    ctx.setLineDash([]);
  };
  // The spread: the band between best ask and best bid, as steps. A gap in
  // the quotes ends one band; the last runs on to now.
  ctx.fillStyle = colors.muted;
  ctx.globalAlpha = 0.12;
  type Quote = { x: number; ask: number; bid: number };
  const band = (run: Quote[], endX: number) => {
    if (!run.length) return;
    const last = run[run.length - 1];
    ctx.beginPath();
    ctx.moveTo(run[0].x, run[0].ask);
    for (let i = 1; i < run.length; i++) { ctx.lineTo(run[i].x, run[i - 1].ask); ctx.lineTo(run[i].x, run[i].ask); }
    ctx.lineTo(endX, last.ask);
    ctx.lineTo(endX, last.bid);
    for (let i = run.length - 1; i > 0; i--) { ctx.lineTo(run[i].x, run[i].bid); ctx.lineTo(run[i].x, run[i - 1].bid); }
    ctx.lineTo(run[0].x, run[0].bid);
    ctx.closePath();
    ctx.fill();
  };
  let run: Quote[] = [];
  for (let i = from; i < samples.length; i++) {
    const { bid, ask, t } = samples[i];
    if (bid == null || ask == null || !Number.isFinite(bid) || !Number.isFinite(ask)) {
      band(run, xOf(t));
      run = [];
      continue;
    }
    run.push({ x: xOf(t), ask: yOf(ask), bid: yOf(bid) });
  }
  band(run, xOf(t1));
  ctx.globalAlpha = 1;
  step(s => s.bid, colors.bid, 1.25);
  step(s => s.ask, colors.ask, 1.25);
  // Dashed, so a fair value is never read as a quote whatever its colour.
  for (const [key, stroke] of fvColor) step(s => s.fvs[key], stroke, 1.5, [4, 3]);

  // Fills: up for buys, down for sells; hollow while the order was only partly filled.
  const r = aligned ? 5 : 4.5;
  for (const fill of fills) {
    const x = xOf(fill.t);
    const y = yOf(fill.price);
    const buy = fill.side === "buy";
    ctx.beginPath();
    if (buy) {
      ctx.moveTo(x, y - r);
      ctx.lineTo(x + r * 0.85, y + r * 0.75);
      ctx.lineTo(x - r * 0.85, y + r * 0.75);
    } else {
      ctx.moveTo(x, y + r);
      ctx.lineTo(x + r * 0.85, y - r * 0.75);
      ctx.lineTo(x - r * 0.85, y - r * 0.75);
    }
    ctx.closePath();
    ctx.lineWidth = 1.25;
    if (fill.partial) {
      ctx.fillStyle = colors.panel;
      ctx.fill();
      ctx.strokeStyle = buy ? colors.bid : colors.ask;
      ctx.stroke();
    } else {
      ctx.fillStyle = buy ? colors.bid : colors.ask;
      ctx.fill();
      ctx.strokeStyle = colors.panel;
      ctx.stroke();
    }
  }

  // Said over the orders it is about, cut out of them so none runs through it.
  if (earlier) {
    const boundary = Math.min(pad.left + plotW, xOf(firstT));
    const note = "Before this, orders and fills only";
    const nw = ctx.measureText(note).width;
    if (boundary - pad.left > nw + 24) {
      ctx.lineJoin = "round";
      ctx.lineWidth = 5;
      ctx.globalCompositeOperation = "destination-out";
      ctx.strokeText(note, boundary - nw - 8, pad.top + 12);
      ctx.globalCompositeOperation = "source-over";
      ctx.fillStyle = colors.muted;
      ctx.fillText(note, boundary - nw - 8, pad.top + 12);
    }
  }

  let tip: string[] | null = null;
  if (o.hoverX != null && o.hoverX >= pad.left && o.hoverX <= pad.left + plotW) {
    const t = t0 + ((o.hoverX - pad.left) / plotW) * (t1 - t0);
    ctx.strokeStyle = colors.muted;
    ctx.lineWidth = 1;
    ctx.setLineDash([3, 3]);
    ctx.beginPath();
    ctx.moveTo(Math.round(o.hoverX) + 0.5, pad.top);
    ctx.lineTo(Math.round(o.hoverX) + 0.5, pad.top + plotH);
    ctx.stroke();
    ctx.setLineDash([]);
    // The state at that moment is the last sample at or before it.
    let at: MarketSample | null = null;
    for (let i = from; i < samples.length && samples[i].t <= t; i++) at = samples[i];
    tip = [`${f.clock(t)} UTC`];
    if (at?.gap) {
      tip.push("No data: this book was not being received");
    } else if (at) {
      if (at.ask != null) tip.push(`Ask ${o.format(at.ask)}`);
      if (at.bid != null) {
        const bps = at.ask != null ? ` · ${(((at.ask - at.bid) / ((at.ask + at.bid) / 2)) * 1e4).toFixed(1)} bps` : "";
        tip.push(`Bid ${o.format(at.bid)}${bps}`);
      }
      const mid = at.bid != null && at.ask != null ? (at.bid + at.ask) / 2 : null;
      for (const key of fvColor.keys()) {
        const fv = at.fvs[key];
        const label = fvColor.size > 1 ? `FV ${f.strategyName(key)}` : "FV";
        if (fv == null) tip.push(`${label} invalid`);
        else tip.push(`${label} ${o.format(fv)}${mid ? ` · ${(((fv - mid) / mid) * 1e4 >= 0 ? "+" : "")}${(((fv - mid) / mid) * 1e4).toFixed(1)} bps` : ""}`);
      }
    }
    if (!at?.gap) {
      const resting = spans.filter(s => s.start <= t && (s.end ?? t1) >= t);
      if (resting.length) tip.push(`Orders ${resting.map(s => `${s.side === "buy" ? "B" : "S"} ${o.format(s.price)}`).join(", ")}`);
      const near = Math.max(1000, (t1 - t0) * 0.015);
      const nearFills = fills.filter(fill => Math.abs(fill.t - t) <= near);
      if (nearFills.length) {
        tip.push(`Fills ${nearFills.map(fill => `${fill.side === "buy" ? "▲" : "▼"}${f.quantity(fill.quantity)}${fill.partial ? " (part)" : ""} @ ${o.format(fill.price)}`).join(", ")}`);
      }
    }
    // Before the prices, where no order was resting either, there is nothing to say.
    if (tip.length === 1) tip = null;
  }
  ctx.restore();

  // On its own price axis, the latest bid and ask sit in tags at the edge.
  for (const { side, price, y } of tags) {
    const x = pad.left + plotW + 2;
    ctx.fillStyle = colors[side];
    ctx.beginPath();
    ctx.roundRect(x, y - 8, pad.right - 4, 16, 3);
    ctx.fill();
    ctx.fillStyle = colors.surface;
    ctx.fillText(o.format(price), x + 4, y + 3.5);
  }
  return tip;
}

export function MarketCanvas(props: Omit<DrawOptions, "hoverX"> & { label: string; className?: string }) {
  const wrap = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const [size, setSize] = useState({ width: 0, height: 0 });
  const [hoverX, setHoverX] = useState<number | null>(null);
  const [tip, setTip] = useState<string[] | null>(null);

  useEffect(() => {
    const element = wrap.current;
    if (!element) return;
    const measure = () => setSize({ width: element.clientWidth, height: element.clientHeight });
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  // Redrawn on every render: the parent re-renders on each book update and every second.
  useLayoutEffect(() => {
    if (!canvas.current || size.width < 10 || size.height < 10) return;
    const lines = draw(canvas.current, size.width, size.height, { ...props, hoverX });
    setTip(previous => (previous?.join("\n") === lines?.join("\n") ? previous : lines));
  });

  return (
    <div
      ref={wrap}
      className={props.className ?? "market-canvas"}
      onPointerMove={event => setHoverX(event.clientX - event.currentTarget.getBoundingClientRect().left)}
      onPointerLeave={() => setHoverX(null)}
    >
      <canvas ref={canvas} role="img" aria-label={props.label} style={{ width: size.width, height: size.height }} />
      {tip && hoverX != null ? (
        <div className="market-canvas__tip" style={{ left: hoverX > size.width / 2 ? undefined : hoverX + 12, right: hoverX > size.width / 2 ? size.width - hoverX + 12 : undefined }}>
          {tip.map((line, i) => <div key={i}>{line}</div>)}
        </div>
      ) : null}
    </div>
  );
}
