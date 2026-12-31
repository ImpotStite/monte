import { useLayoutEffect, useRef, type CSSProperties, type ReactNode } from "react";
import { cx } from "./cx.ts";
import "./Skeleton.css";

/** A wait shorter than this shows nothing: a skeleton that blinks is worse than none. As in Skeleton.css. */
const SHOW_AFTER_MS = 120;

const size = (value: number | string | undefined) => (typeof value === "number" ? `${value}px` : value);

/**
 * Stands for a control, of a given height, or for a piece of text: without one
 * it takes the line of the text around it, so a line of bones is exactly as
 * tall as the line that replaces it.
 */
export function Bone({ w, h, round, className, style }: { w?: number | string; h?: number | string; round?: boolean; className?: string; style?: CSSProperties }) {
  return <span className={cx("ds-bone", h != null && "ds-bone--block", round && "ds-bone--round", className)} style={{ width: size(w), height: size(h), ...style }} aria-hidden="true" />;
}

/** Stands for a chart: its grid and the labels of its axis. The curve is not guessed. */
export function ChartBone({ height, fill, className }: { height?: number; /** At least `height`, and what the cards beside it give. */ fill?: boolean; className?: string }) {
  return (
    <div className={cx("ds-chart-bone", className)} style={fill ? { flex: "1 1 auto", minHeight: height } : { height }} aria-hidden="true">
      {[0, 1, 2, 3].map(line => <span key={line} className="ds-chart-bone__line"><Bone w={36} /></span>)}
    </div>
  );
}

/**
 * What a page, or a part of one, is drawn as until it is here: its own layout
 * and the words already known, with bones where the data goes. It cannot be
 * operated, and is announced once by name.
 */
export function Skeleton({ label, className, children }: { label: string; className?: string; children: ReactNode }) {
  const root = useRef<HTMLDivElement>(null);
  // Once one was seen, what replaces it takes its place without an entrance:
  // it would fade out what is already there. The frame forgets on navigating.
  useLayoutEffect(() => {
    const frame = root.current?.closest<HTMLElement>(".frame__page");
    const timer = setTimeout(() => { if (frame) frame.dataset.skeleton = ""; }, SHOW_AFTER_MS);
    return () => clearTimeout(timer);
  }, []);
  return (
    <div ref={root} className={cx("ds-skeleton", className)}>
      <span className="sr-only" role="status">Loading {label}…</span>
      <div className="ds-skeleton__body" inert>{children}</div>
    </div>
  );
}
