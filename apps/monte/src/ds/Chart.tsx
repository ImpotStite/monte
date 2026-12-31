import type { CSSProperties, KeyboardEvent, PointerEvent, ReactNode } from "react";
import { useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import { dayTimeLabel, timeTicks } from "../lib/timeTicks.ts";
import { cx } from "./cx.ts";
import "./Chart.css";
import { lowerBound, nearestByTime } from "../lib/search.ts";

export interface Point { t: number; v: number }

export interface Series {
  key: string;
  label: string;
  /** A CSS color, usually a chart token: "var(--chart-1)". */
  color: string;
  points: Point[];
  /** Fill toward the baseline (or the bottom without one) with a fading gradient. */
  area?: boolean;
  dashed?: boolean;
  /**
   * Colored by sign instead of `color`: positive above the baseline,
   * negative below it, each filled toward the baseline.
   */
  signed?: boolean;
  /** The latest value in a tag on the value axis. */
  tag?: boolean;
}

export interface Band { upper: Point[]; lower: Point[]; color: string; label: string }

/** An event at a time and value: ▲ for "up" (a buy), ▼ for "down" (a sell). */
export interface Marker { key: string; t: number; v: number; dir: "up" | "down"; color: string; label: string }

export interface TimeChartProps {
  series: Series[];
  bands?: Band[];
  height?: number;
  /** Values in the readout and the tag. */
  format: (value: number) => string;
  /** The value in the tag at a line's end, where a unit has no room; `format` otherwise. */
  formatTag?: (value: number) => string;
  /** Time on the axis; round clock times by default. */
  formatTime?: (t: number) => string;
  /**
   * Time in the readout. By default a UTC clock time (with the day over long
   * ranges) and "UTC" after it; a chart whose times are not clock times
   * (time since a start, say) passes its own, printed as it is.
   */
  formatTipTime?: (t: number) => string;
  label: string;
  empty?: ReactNode;
  markers?: Marker[];
  /** A reference value always in view, drawn as the strongest horizontal rule: usually zero. */
  baseline?: number;
  /** Leave out the time labels, for a chart stacked above another that shows them. */
  hideTime?: boolean;
  /** Fewer value gridlines, for short charts. */
  compact?: boolean;
  /** A series to bring forward; the rest fade. */
  emphasis?: string | null;
  /** The hovered time, when charts share one; with onHover, the chart follows it. */
  hoverT?: number | null;
  onHover?: (t: number | null) => void;
}

const PAD = { top: 12, right: 64, bottom: 26, left: 4 };

function useWidth<T extends HTMLElement>(fallback = 640) {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(fallback);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const measure = () => setWidth(el.clientWidth || fallback);
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, [fallback]);
  return [ref, width] as const;
}

function niceStep(span: number, count: number): number {
  const raw = span / Math.max(1, count);
  const magnitude = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 2.5, 5, 10].map(m => m * magnitude).find(s => s >= raw * (1 - 1e-9)) ?? raw;
}

export function niceTicks(min: number, max: number, count = 4): { ticks: number[]; step: number } {
  if (!(max > min)) return { ticks: [min], step: 1 };
  const step = niceStep(max - min, count);
  const ticks: number[] = [];
  for (let v = Math.ceil(min / step - 1e-9) * step; v <= max + step * 1e-9; v += step) ticks.push(Number(v.toFixed(10)));
  return { ticks, step };
}

/** Axis labels with only the decimals the step needs: 0, 50, 100 rather than 0.00, 50.00. */
export function axisNumber(step: number) {
  const decimals = Math.max(0, Math.min(8, -Math.floor(Math.log10(step) + 1e-9)));
  const compact = step >= 1000;
  return (v: number) => {
    if (Object.is(v, -0) || Math.abs(v) < step * 1e-6) return "0";
    const text = compact
      ? new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(v)
      : v.toLocaleString("en-US", { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
    return text.replace("-", "\u2212");
  };
}

const tipTime = (t: number) => new Date(t).toISOString().slice(11, 19);

/** Lines over time with a right-hand value axis, an end dot and a hover readout. */
export function TimeChart({
  series, bands = [], height = 240, format, formatTag, formatTime, formatTipTime, label, empty, markers = [],
  baseline, hideTime = false, compact = false, emphasis = null, hoverT, onHover,
}: TimeChartProps) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [ownHover, setOwnHover] = useState<number | null>(null);
  // With a shared hover, only the chart under the pointer shows the readout.
  const [inside, setInside] = useState(false);
  // With the keyboard on the chart, the readout is announced as it moves.
  const [focused, setFocused] = useState(false);
  const ids = useId().replace(/:/g, "");
  const pad = { ...PAD, bottom: hideTime ? 4 : PAD.bottom };

  const geometry = useMemo(() => {
    const all = series.flatMap(s => s.points).concat(bands.flatMap(b => b.upper.concat(b.lower)), markers.map(m => ({ t: m.t, v: m.v })));
    const finitePoints = all.filter(p => Number.isFinite(p.v) && Number.isFinite(p.t));
    if (finitePoints.length < 2) return null;
    let tMin = Infinity, tMax = -Infinity, vMin = Infinity, vMax = -Infinity;
    for (const p of finitePoints) {
      tMin = Math.min(tMin, p.t); tMax = Math.max(tMax, p.t);
      vMin = Math.min(vMin, p.v); vMax = Math.max(vMax, p.v);
    }
    if (baseline != null) { vMin = Math.min(vMin, baseline); vMax = Math.max(vMax, baseline); }
    if (vMin === vMax) { vMin -= 1; vMax += 1; }
    const padV = (vMax - vMin) * 0.08;
    // Keep the baseline on the edge when every value is on one side of it.
    if (baseline == null || vMin < baseline) vMin -= padV;
    if (baseline == null || vMax > baseline) vMax += padV;
    const innerW = Math.max(10, width - pad.left - pad.right);
    const innerH = Math.max(4, height - pad.top - pad.bottom);
    const x = (t: number) => pad.left + ((t - tMin) / Math.max(1, tMax - tMin)) * innerW;
    const y = (v: number) => pad.top + (1 - (v - vMin) / (vMax - vMin)) * innerH;
    return { tMin, tMax, vMin, vMax, x, y, innerW, innerH };
  }, [series, bands, markers, width, height, baseline, pad.bottom]);

  // Every moment any series has a value at, in order and once each: the
  // cursor snaps to these, so a series that starts later is reachable too.
  const base = useMemo(() => {
    const times = new Set<number>();
    for (const s of series) for (const p of s.points) if (Number.isFinite(p.v) && Number.isFinite(p.t)) times.add(p.t);
    return Array.from(times).sort((a, b) => a - b).map(t => ({ t }));
  }, [series]);

  if (!geometry) {
    return <div className="ds-chart ds-chart__empty" style={{ height }} ref={ref}>{empty ?? "Not enough data yet"}</div>;
  }
  const { x, y, vMin, vMax, tMin, tMax, innerH, innerW } = geometry;
  const bottom = pad.top + innerH;
  const path = (points: Point[]) => {
    let d = "";
    let pen = false;
    for (const p of points) {
      if (!Number.isFinite(p.v)) { pen = false; continue; }
      d += `${pen ? "L" : "M"}${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`;
      pen = true;
    }
    return d;
  };
  const yAxis = niceTicks(vMin, vMax, compact ? 2 : 4);
  const yLabel = axisNumber(yAxis.step);
  const time = timeTicks(tMin, tMax, Math.max(2, Math.floor(innerW / 110)));
  const timeLabel = formatTime ?? time.format;
  const zeroY = baseline != null ? y(baseline) : bottom;

  // The points are in time order: a binary search, not a scan, on every pointer move.
  const nearest = (t: number) => nearestByTime(base, t);
  const controlled = onHover != null;
  const hoverAt = controlled ? hoverT ?? null : ownHover;
  const hoverPoint = hoverAt != null && hoverAt >= tMin && hoverAt <= tMax ? nearest(hoverAt) : null;
  const setHover = (t: number | null) => (controlled ? onHover(t) : setOwnHover(t));

  // Left and Right step through the moments, Home and End go to the ends.
  const onKey = (event: KeyboardEvent<HTMLDivElement>) => {
    if (!base.length) return;
    const last = base.length - 1;
    const at = hoverPoint ? lowerBound(base, hoverPoint.t) : null;
    let next: number | null;
    if (event.key === "ArrowRight") next = at == null ? 0 : Math.min(last, at + 1);
    else if (event.key === "ArrowLeft") next = at == null ? last : Math.max(0, at - 1);
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = last;
    else if (event.key === "Escape" && hoverPoint) { event.preventDefault(); setHover(null); return; }
    else return;
    event.preventDefault();
    setInside(true);
    setHover(base[next].t);
  };

  const onMove = (event: PointerEvent<SVGSVGElement>) => {
    if (!base.length) return;
    const rect = event.currentTarget.getBoundingClientRect();
    const px = event.clientX - rect.left;
    const t = tMin + ((px - pad.left) / innerW) * (tMax - tMin);
    setHover(Math.max(tMin, Math.min(tMax, t)));
  };

  const valueAt = (points: Point[], t: number) => {
    let best: Point | null = null;
    for (const p of points) if (p.t <= t && Number.isFinite(p.v)) best = p;
    return best?.v;
  };

  const tipTimeText = (t: number) => formatTipTime
    ? formatTipTime(t)
    // Over more than a day and a half the hour alone is ambiguous: the day comes with it.
    : `${tMax - tMin > 36 * 3_600_000 ? dayTimeLabel(t) : tipTime(t)} UTC`;
  const tipLeft = hoverPoint ? Math.min(width - 170, Math.max(0, x(hoverPoint.t) + 12)) : 0;
  const faded = (key: string) => emphasis != null && emphasis !== key;
  const signColor = (v: number) => (baseline != null && v < baseline ? "var(--color-neg)" : "var(--color-pos)");
  const strokeOf = (s: Series, v?: number) => (s.signed && v != null ? signColor(v) : s.color);

  // Value tags on the axis, nudged apart when two would overlap.
  const tags = series
    .filter(s => s.tag)
    .map(s => {
      const last = [...s.points].reverse().find(p => Number.isFinite(p.v));
      return last ? { s, v: last.v, y: y(last.v) } : null;
    })
    .filter((tag): tag is { s: Series; v: number; y: number } => tag != null)
    .sort((a, b) => a.y - b.y);
  for (let i = 1; i < tags.length; i++) tags[i].y = Math.max(tags[i].y, tags[i - 1].y + 18);
  const hiddenLabel = (v: number) => tags.some(tag => Math.abs(tag.y - y(v)) < 17);

  return (
    <div
      className="ds-chart"
      ref={ref}
      style={{ height }}
      tabIndex={0}
      role="group"
      aria-label={`${label}. Left and right arrows step through the values.`}
      onKeyDown={onKey}
      onFocus={event => { if (event.target === event.currentTarget) setFocused(true); }}
      onBlur={() => { setFocused(false); setInside(false); setHover(null); }}
    >
      <svg width={width} height={height} role="img" aria-label={label} onPointerMove={onMove} onPointerEnter={() => setInside(true)} onPointerLeave={() => { setInside(false); setHover(null); }}>
        <defs>
          <clipPath id={`${ids}-above`}><rect x={0} y={0} width={width} height={Math.max(0, zeroY)} /></clipPath>
          <clipPath id={`${ids}-below`}><rect x={0} y={zeroY} width={width} height={Math.max(0, height - zeroY)} /></clipPath>
          <linearGradient id={`${ids}-pos`} gradientUnits="userSpaceOnUse" x1="0" x2="0" y1={pad.top} y2={zeroY}>
            <stop offset="0%" stopColor="var(--color-pos)" stopOpacity={0.24} />
            <stop offset="100%" stopColor="var(--color-pos)" stopOpacity={0.02} />
          </linearGradient>
          <linearGradient id={`${ids}-neg`} gradientUnits="userSpaceOnUse" x1="0" x2="0" y1={zeroY} y2={bottom}>
            <stop offset="0%" stopColor="var(--color-neg)" stopOpacity={0.02} />
            <stop offset="100%" stopColor="var(--color-neg)" stopOpacity={0.24} />
          </linearGradient>
          {series.filter(s => s.area && !s.signed).map(s => (
            <linearGradient key={s.key} id={`${ids}-${s.key}`} x1="0" x2="0" y1="0" y2="1">
              <stop offset="0%" stopColor={s.color} stopOpacity={0.28} />
              <stop offset="100%" stopColor={s.color} stopOpacity={0} />
            </linearGradient>
          ))}
        </defs>
        {yAxis.ticks.map(v => (
          <g key={v}>
            {baseline == null || Math.abs(v - baseline) > yAxis.step * 1e-6
              ? <line className="ds-chart__grid" x1={pad.left} x2={width - pad.right + 8} y1={y(v)} y2={y(v)} />
              : null}
            {hiddenLabel(v) ? null : <text className="ds-chart__axis" x={width - pad.right + 14} y={y(v) + 4}>{yLabel(v)}</text>}
          </g>
        ))}
        {baseline != null ? <line className="ds-chart__baseline" x1={pad.left} x2={width - pad.right + 8} y1={zeroY} y2={zeroY} /> : null}
        {hideTime ? null : time.ticks.map(t => (
          <text key={t} className="ds-chart__axis" x={x(t)} y={height - 6} textAnchor="middle">{timeLabel(t)}</text>
        ))}
        {bands.map(band => {
          const upper = band.upper.filter(p => Number.isFinite(p.v));
          const lower = band.lower.filter(p => Number.isFinite(p.v));
          if (upper.length < 2 || lower.length < 2) return null;
          const d = `${path(upper)}L${lower.slice().reverse().map(p => `${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join("L")}Z`;
          return <path key={band.label} className="ds-chart__band" d={d} fill={band.color} />;
        })}
        {series.map(s => {
          const points = s.points.filter(p => Number.isFinite(p.v));
          if (points.length < 2) return null;
          const line = path(points);
          const last = points[points.length - 1];
          const fillTo = s.signed ? zeroY : baseline != null ? zeroY : bottom;
          const area = `${line}L${x(last.t).toFixed(1)},${fillTo.toFixed(1)}L${x(points[0].t).toFixed(1)},${fillTo.toFixed(1)}Z`;
          const lineClass = cx("ds-chart__line", s.dashed && "ds-chart__line--dashed");
          return (
            <g key={s.key} className={cx("ds-chart__series", faded(s.key) && "ds-chart__series--faded")}>
              {s.signed ? (
                <>
                  <path d={area} fill={`url(#${ids}-pos)`} clipPath={`url(#${ids}-above)`} />
                  <path d={area} fill={`url(#${ids}-neg)`} clipPath={`url(#${ids}-below)`} />
                  <path className={lineClass} d={line} stroke="var(--color-pos)" clipPath={`url(#${ids}-above)`} />
                  <path className={lineClass} d={line} stroke="var(--color-neg)" clipPath={`url(#${ids}-below)`} />
                </>
              ) : (
                <>
                  {s.area ? <path d={area} fill={`url(#${ids}-${s.key})`} /> : null}
                  <path className={cx(lineClass, emphasis === s.key && "ds-chart__line--strong")} d={line} stroke={s.color} />
                </>
              )}
              {!s.dashed ? (
                <>
                  <circle className="ds-chart__end-halo" cx={x(last.t)} cy={y(last.v)} r={7} fill={strokeOf(s, last.v)} />
                  <circle cx={x(last.t)} cy={y(last.v)} r={3.5} fill={strokeOf(s, last.v)} />
                </>
              ) : null}
            </g>
          );
        })}
        {markers.map(m => {
          const cx = x(m.t);
          const cy = y(m.v);
          const d = m.dir === "up"
            ? `M${cx},${cy - 4}L${cx + 4.5},${cy + 3.5}L${cx - 4.5},${cy + 3.5}Z`
            : `M${cx},${cy + 4}L${cx + 4.5},${cy - 3.5}L${cx - 4.5},${cy - 3.5}Z`;
          return <path key={m.key} className="ds-chart__marker" d={d} fill={m.color}><title>{m.label}</title></path>;
        })}
        {tags.map(tag => (
          <g key={tag.s.key} className="ds-chart__tag" transform={`translate(${width - pad.right + 8},${tag.y})`}>
            <rect x={0} y={-9} rx={4} width={pad.right - 8} height={18} style={{ "--tag": strokeOf(tag.s, tag.v) } as CSSProperties} />
            <text x={6} y={4}>{(formatTag ?? format)(tag.v)}</text>
          </g>
        ))}
        {hoverPoint ? (
          <g>
            <line className="ds-chart__cursor" x1={x(hoverPoint.t)} x2={x(hoverPoint.t)} y1={pad.top} y2={bottom} />
            {series.map(s => {
              const v = valueAt(s.points, hoverPoint.t);
              return v == null ? null : <circle key={s.key} cx={x(hoverPoint.t)} cy={y(v)} r={3.5} fill={strokeOf(s, v)} stroke="var(--color-surface)" strokeWidth={2} />;
            })}
          </g>
        ) : null}
      </svg>
      {/* Always there, so a reader hears it change; live only while the keyboard is on the chart. */}
      <div aria-live={focused ? "polite" : "off"} aria-atomic="true">
      {hoverPoint && (!controlled || inside) ? (
        <div className="ds-chart__tip" style={{ left: tipLeft }}>
          <div className="ds-chart__tip-time">{tipTimeText(hoverPoint.t)}</div>
          {series.map(s => {
            const v = valueAt(s.points, hoverPoint.t);
            return v == null ? null : (
              <div className={cx("ds-chart__tip-row", faded(s.key) && "ds-chart__tip-row--faded")} key={s.key}>
                <span className={cx("ds-swatch", s.dashed ? "ds-swatch--dashed" : "ds-swatch--line")} style={{ "--swatch": strokeOf(s, v) } as CSSProperties} />
                {s.label}
                <b>{format(v)}</b>
              </div>
            );
          })}
        </div>
      ) : null}
      </div>
    </div>
  );
}

export interface LegendItem { key?: string; label: string; color: string; kind?: "line" | "dashed" | "band" | "box" }

/**
 * Names the series. With onHover, pointing at an item or focusing it brings
 * its series forward in the chart (pass the item's key, or its label without
 * one).
 */
export function Legend({ items, active = null, onHover }: {
  items: LegendItem[];
  active?: string | null;
  onHover?: (key: string | null) => void;
}) {
  return (
    <div className="ds-legend" onPointerLeave={onHover ? () => onHover(null) : undefined}>
      {items.map(item => {
        const key = item.key ?? item.label;
        const swatch = <span className={cx("ds-swatch", item.kind && item.kind !== "box" && `ds-swatch--${item.kind}`)} style={{ "--swatch": item.color } as CSSProperties} />;
        const faded = active != null && active !== key;
        if (!onHover) {
          return <span className={cx("ds-legend__item", faded && "ds-legend__item--faded")} key={key}>{swatch}{item.label}</span>;
        }
        return (
          <button
            type="button"
            className={cx("ds-legend__item", "ds-legend__item--interactive", faded && "ds-legend__item--faded")}
            key={key}
            onPointerEnter={() => onHover(key)}
            onFocus={() => onHover(key)}
            onBlur={() => onHover(null)}
          >
            {swatch}
            {item.label}
          </button>
        );
      })}
    </div>
  );
}

/** A tiny trend line; `baseline` draws a dashed reference, usually zero. */
export function Sparkline({ values, width = 96, height = 24, tone, baseline }: {
  values: number[];
  width?: number;
  height?: number;
  tone?: "pos" | "neg" | "accent" | "";
  baseline?: number;
}) {
  const clean = values.filter(Number.isFinite);
  if (clean.length < 2) return <svg className="ds-spark" width={width} height={height} aria-hidden="true" />;
  let min = Math.min(...clean);
  let max = Math.max(...clean);
  if (baseline != null) { min = Math.min(min, baseline); max = Math.max(max, baseline); }
  if (min === max) { min -= 1; max += 1; }
  const x = (i: number) => (i / (clean.length - 1)) * width;
  const y = (v: number) => 2 + (1 - (v - min) / (max - min)) * (height - 4);
  const d = clean.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join("");
  return (
    <svg className={cx("ds-spark", tone && `ds-spark--${tone}`)} width={width} height={height} aria-hidden="true">
      {baseline != null ? <line x1={0} x2={width} y1={y(baseline)} y2={y(baseline)} /> : null}
      <path d={d} />
    </svg>
  );
}
