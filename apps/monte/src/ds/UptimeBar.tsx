import type { ReactNode } from "react";
import "./UptimeBar.css";

export type UptimeTone = "ok" | "warning" | "critical" | "none";
export interface UptimeSegment { tone: UptimeTone; tip: string }

/**
 * One row: a name, a run of equal bars with the oldest on the left, each
 * coloured by how it went, and how it is now. Healthy bars stay grey so a
 * problem is the only colour; unknown ones are hatched. Rows share their
 * columns, so a list of them reads down as well as across, over one
 * `UptimeAxis`.
 */
export function UptimeBar({ title, status, segments, label }: {
  title: ReactNode;
  status?: ReactNode;
  segments: UptimeSegment[];
  /** What the bars say, for a screen reader. */
  label: string;
}) {
  return (
    <div className="ds-uptime">
      <span className="ds-uptime__title">{title}</span>
      <div className="ds-uptime__bars" role="img" aria-label={label}>
        {segments.map((segment, i) => (
          <span key={i} className={`ds-uptime__bar ds-uptime__bar--${segment.tone}`} data-tip={segment.tip} />
        ))}
      </div>
      <span className="ds-uptime__status">{status}</span>
    </div>
  );
}

/** Where the bars above it start and end. */
export function UptimeAxis({ start, end }: { start: string; end: string }) {
  return (
    <div className="ds-uptime ds-uptime--axis" aria-hidden>
      <span className="ds-uptime__ends"><span>{start}</span><span>{end}</span></span>
    </div>
  );
}
