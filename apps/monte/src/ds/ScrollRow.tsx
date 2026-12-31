import { useEffect, useLayoutEffect, useRef, type HTMLAttributes, type ReactNode } from "react";
import { cx } from "./cx.ts";
import { markFade } from "./scrollFade.ts";
import "./ScrollRow.css";

/**
 * A row of items (tags, pills, figures) on one line that scrolls sideways
 * when it does not fit, rather than breaking onto a second line and moving
 * everything under it. A side with more to see fades out, so the cut reads
 * as "more this way"; a side with nothing more stays crisp.
 *
 * A vertical wheel scrolls it sideways while it can still move that way, so
 * a mouse without a horizontal wheel reaches the end; at either end the page
 * scrolls as usual. Focus moving to a hidden item brings it into view.
 *
 * Not for rows holding a menu or popover: the scroll would clip it.
 */
export function ScrollRow({ as: Tag = "div", className, children, ...rest }: HTMLAttributes<HTMLElement> & {
  as?: "div" | "span" | "dl";
  children: ReactNode;
}) {
  const ref = useRef<HTMLElement | null>(null);

  // Content changes with every render, so the fades are measured after each.
  useLayoutEffect(() => markFade(ref.current, "x"));

  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const update = () => markFade(el, "x");
    const onWheel = (event: WheelEvent) => {
      if (event.ctrlKey || Math.abs(event.deltaX) >= Math.abs(event.deltaY)) return;
      const max = el.scrollWidth - el.clientWidth;
      if (max <= 0) return;
      const room = event.deltaY > 0 ? el.scrollLeft < max - 1 : el.scrollLeft > 0;
      if (!room) return;
      event.preventDefault();
      el.scrollLeft += event.deltaY;
    };
    const observer = typeof ResizeObserver === "function" ? new ResizeObserver(update) : null;
    observer?.observe(el);
    el.addEventListener("scroll", update, { passive: true });
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      observer?.disconnect();
      el.removeEventListener("scroll", update);
      el.removeEventListener("wheel", onWheel);
    };
  }, []);

  return (
    <Tag ref={ref as never} className={cx("ds-scroll-row", className)} {...rest}>
      {children}
    </Tag>
  );
}
