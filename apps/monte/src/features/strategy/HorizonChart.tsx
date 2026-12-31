// Net markout at each horizon after a fill, as one curve: a dot per horizon
// on a stem from zero, joined so the shape reads at a glance (edge that holds,
// decays or turns against us). Colors are the horizons' own, the same as in
// the cumulative chart, and pointing at a horizon brings its line forward
// there. The figures sit under the axis, one per horizon.

import { useLayoutEffect, useRef, useState } from "react";
import { axisNumber, cx, niceTicks } from "../../ds/index.ts";

export interface HorizonPoint { key: string; label: string; color: string; value: number | null }

const PAD = { top: 14, right: 56, left: 4 };
const LABELS_PX = 40;

export function HorizonChart({ points, height, format, label, active, onHover }: {
  points: HorizonPoint[];
  height: number;
  format: (value: number) => string;
  label: string;
  active: string | null;
  onHover: (key: string | null) => void;
}) {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(360);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const measure = () => setWidth(el.clientWidth || 360);
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  const values = points.map(p => p.value).filter((v): v is number => v != null && Number.isFinite(v));
  if (!values.length) {
    return <div ref={ref} className="ds-chart ds-chart__empty" style={{ height }}>Markouts appear after the first fills</div>;
  }
  let min = Math.min(0, ...values);
  let max = Math.max(0, ...values);
  if (min === max) { min -= 1; max += 1; }
  const room = (max - min) * 0.12;
  if (max > 0) max += room;
  if (min < 0) min -= room;
  const plotH = Math.max(40, height - PAD.top - LABELS_PX);
  const plotW = Math.max(40, width - PAD.left - PAD.right);
  const slot = plotW / points.length;
  const x = (i: number) => PAD.left + slot * (i + 0.5);
  const y = (v: number) => PAD.top + (1 - (v - min) / (max - min)) * plotH;
  const axis = niceTicks(min, max, 3);
  const tick = axisNumber(axis.step);
  const zero = y(0);
  const bottom = PAD.top + plotH;
  const shown = points.map((p, i) => ({ ...p, i, ok: p.value != null && Number.isFinite(p.value) }));
  const line = shown.filter(p => p.ok).map((p, n) => `${n ? "L" : "M"}${x(p.i).toFixed(1)},${y(p.value as number).toFixed(1)}`).join("");

  return (
    <div ref={ref} className="ds-chart horizon-chart" style={{ height }}>
      <svg width={width} height={height} role="img" aria-label={label} onPointerLeave={() => onHover(null)}>
        {axis.ticks.map(v => (
          <g key={v}>
            {Math.abs(v) > axis.step * 1e-6 ? <line className="ds-chart__grid" x1={PAD.left} x2={width - PAD.right + 8} y1={y(v)} y2={y(v)} /> : null}
            <text className="ds-chart__axis" x={width - PAD.right + 14} y={y(v) + 4}>{tick(v)}</text>
          </g>
        ))}
        <line className="ds-chart__baseline" x1={PAD.left} x2={width - PAD.right + 8} y1={zero} y2={zero} />
        {shown.map(p => p.ok ? (
          <line key={`stem-${p.key}`} className={cx("horizon-chart__stem", active != null && active !== p.key && "horizon-chart__faded")} x1={x(p.i)} x2={x(p.i)} y1={zero} y2={y(p.value as number)} />
        ) : null)}
        <path className="horizon-chart__line" d={line} />
        {shown.map(p => {
          const on = active === p.key;
          return (
            <g key={p.key} className={cx("horizon-chart__point", active != null && !on && "horizon-chart__faded")} onPointerEnter={() => onHover(p.key)}>
              {/* The hit area is the whole column, not the dot. */}
              <rect x={x(p.i) - slot / 2} y={0} width={slot} height={height} fill="transparent" />
              {on ? <line className="ds-chart__cursor" x1={x(p.i)} x2={x(p.i)} y1={PAD.top} y2={bottom} /> : null}
              {p.ok ? (
                <circle cx={x(p.i)} cy={y(p.value as number)} r={on ? 6.5 : 5} fill={p.color} stroke="var(--color-surface)" strokeWidth={2} />
              ) : null}
              <text className="horizon-chart__label" x={x(p.i)} y={bottom + 16} textAnchor="middle">{p.label}</text>
              <text
                className={cx("horizon-chart__value", p.ok && ((p.value as number) >= 0 ? "horizon-chart__value--pos" : "horizon-chart__value--neg"))}
                x={x(p.i)}
                y={bottom + 32}
                textAnchor="middle"
              >
                {p.ok ? format(p.value as number) : "—"}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
