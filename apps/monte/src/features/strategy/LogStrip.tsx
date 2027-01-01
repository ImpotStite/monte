import { useMemo, useRef, type KeyboardEvent, type PointerEvent } from "react";
import { cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { binAfter, countInBins, countInWindow, logBins, spanOf, type Tally, type TimeWindow } from "../../lib/logActivity.ts";
import { timeTicks } from "../../lib/timeTicks.ts";
import type { LogLine } from "../../lib/types.ts";

const BINS = 120;

const time = (ms: number) => f.clockMs(ms).slice(0, 8);
/** "11:47:50–11:48:00", in UTC like the lines below. */
export const windowLabel = ({ from, to }: TimeWindow) => `${time(from)}–${time(to)}`;

function contents({ lines, errors, warnings }: Tally) {
  return [
    `${lines} ${f.plural(lines, "line")}`,
    errors ? `${errors} ${f.plural(errors, "error")}` : "",
    warnings ? `${warnings} ${f.plural(warnings, "warning")}` : "",
  ].filter(Boolean).join(" · ");
}

/**
 * When the log's lines were written, errors in red at the foot of each bar.
 * Dragging across it, or a press on one bar, leaves the log with that window
 * of time. The bars count the lines that match the log's filter, over the
 * time the whole log covers, so filtering does not move the clock.
 */
export function LogStrip({ log, matching, chosen, onChoose }: {
  log: readonly LogLine[];
  matching: readonly LogLine[];
  chosen: TimeWindow | null;
  onChoose: (window: TimeWindow | null) => void;
}) {
  const bins = useMemo(() => countInBins(logBins(log, BINS), matching), [log, matching]);
  const track = useRef<HTMLDivElement>(null);
  // Where a drag, or a selection with the keyboard, began and where it is now.
  const anchor = useRef<TimeWindow>(null);
  const head = useRef<TimeWindow>(null);
  if (bins.length < 2) return null;

  const start = bins[0].from;
  const end = bins[bins.length - 1].to;
  const share = (ms: number) => Math.min(1, Math.max(0, (ms - start) / (end - start)));
  const most = Math.max(1, ...bins.map(bin => bin.lines));

  const choose = (from: TimeWindow, to: TimeWindow) => {
    head.current = to;
    const next = spanOf(from, to);
    if (next.from !== chosen?.from || next.to !== chosen.to) onChoose(next);
  };
  const binAt = (event: PointerEvent) => {
    const box = track.current!.getBoundingClientRect();
    const index = Math.floor(((event.clientX - box.left) / box.width) * bins.length);
    return bins[Math.min(bins.length - 1, Math.max(0, index))];
  };
  const onPointerDown = (event: PointerEvent<HTMLDivElement>) => {
    if (event.button !== 0) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    anchor.current = binAt(event);
    choose(anchor.current, anchor.current);
  };
  const onPointerMove = (event: PointerEvent<HTMLDivElement>) => {
    if (anchor.current && event.currentTarget.hasPointerCapture(event.pointerId)) choose(anchor.current, binAt(event));
  };

  const onKeyDown = (event: KeyboardEvent) => {
    if (event.key === "Escape" && chosen) {
      event.stopPropagation();
      onChoose(null);
      return;
    }
    const step = event.key === "ArrowLeft" ? -1 : event.key === "ArrowRight" ? 1 : 0;
    if (!step || event.metaKey || event.ctrlKey || event.altKey) return;
    event.preventDefault();
    event.stopPropagation();
    // The first arrow lands on the newest bar; from there each one moves it, and Shift stretches it.
    const at = chosen && head.current ? binAfter(bins, head.current.from) : -1;
    const next = bins[at < 0 ? bins.length - 1 : Math.min(bins.length - 1, Math.max(0, at + step))];
    if (!event.shiftKey || !chosen || !anchor.current) anchor.current = next;
    choose(anchor.current, next);
  };

  const inside = chosen ? bins.filter(bin => bin.from < chosen.to && bin.to > chosen.from) : [];
  const { ticks, format } = timeTicks(start, end, 8);
  return (
    <div className="log-strip">
      <div
        ref={track}
        className="log-strip__track"
        role="slider"
        tabIndex={0}
        aria-label="Window of time. Arrows move it, Shift with an arrow stretches it, Escape shows the whole log"
        aria-valuemin={0}
        aria-valuemax={bins.length - 1}
        aria-valuenow={chosen ? Math.max(0, bins.indexOf(inside[0])) : bins.length - 1}
        aria-valuetext={chosen ? `${windowLabel(chosen)}, ${contents(countInWindow(matching, chosen))}` : "The whole log"}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onKeyDown={onKeyDown}
      >
        {chosen ? <span className="log-strip__window" style={{ left: `${share(chosen.from) * 100}%`, right: `${(1 - share(chosen.to)) * 100}%` }} /> : null}
        {bins.map(bin => (
          <span
            key={bin.from}
            className={cx("log-strip__bin", chosen && !inside.includes(bin) && "is-out")}
            data-tip={`${windowLabel(bin)}\n${contents(bin)}`}
          >
            <span className="log-strip__bar" style={{ height: `${(bin.lines / most) * 100}%` }}>
              {bin.warnings ? <span className="log-strip__warnings" style={{ flexGrow: bin.warnings }} /> : null}
              {bin.errors ? <span className="log-strip__errors" style={{ flexGrow: bin.errors }} /> : null}
              {bin.lines > bin.errors + bin.warnings ? <span className="log-strip__rest" style={{ flexGrow: bin.lines - bin.errors - bin.warnings }} /> : null}
            </span>
          </span>
        ))}
      </div>
      <div className="log-strip__axis" aria-hidden="true">
        {ticks.filter(t => share(t) > 0.03 && share(t) < 0.97).map(t => <span key={t} style={{ left: `${share(t) * 100}%` }}>{format(t)}</span>)}
      </div>
    </div>
  );
}
