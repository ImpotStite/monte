import type { ReactNode } from "react";
import { cx } from "./cx.ts";
import "./Stat.css";

export function StatGroup({ children, min = 150, label }: { children: ReactNode; min?: number; label?: string }) {
  return (
    <div className="ds-stats" style={{ ["--stat-min" as string]: `${min}px` }} role="group" aria-label={label}>
      {children}
    </div>
  );
}

export interface StatProps {
  label: ReactNode;
  value: ReactNode;
  /** Explains the figure; shown as a tooltip on the label. */
  info?: string;
  sub?: ReactNode;
  tone?: "pos" | "neg" | "warning" | "critical" | "";
  /** The value's unit, said quietly after it. */
  unit?: string;
  /** Anything under the value: a meter, a trend line. */
  extra?: ReactNode;
}

export function Stat({ label, value, info, sub, tone, unit, extra }: StatProps) {
  const toneClass = tone === "warning" ? "warning-text" : tone === "critical" ? "critical-text" : tone;
  return (
    <div className="ds-stat">
      <div className="ds-stat__label">
        {/* The explanation hangs on the label itself: a dotted underline on
            hover or focus says there is more, with no icon beside every figure. */}
        {info ? <span className="ds-term" data-tip={info} tabIndex={0}>{label}<span className="sr-only">: {info}</span></span> : label}
      </div>
      <div className={cx("ds-stat__value", toneClass)}>{value}{unit ? <span className="ds-stat__unit">{unit}</span> : null}</div>
      {sub != null && sub !== "" ? <div className="ds-stat__sub">{sub}</div> : null}
      {extra ? <div className="ds-stat__extra">{extra}</div> : null}
    </div>
  );
}
