import { useEffect, useLayoutEffect, useRef, type HTMLAttributes, type ReactNode, type RefObject } from "react";
import { cx } from "./cx.ts";
import { markFade } from "./scrollFade.ts";
import "./ScrollArea.css";

/**
 * A box that scrolls down when it holds too much, and fades at the end where
 * there is more, so a list cut by its card reads as going on.
 */
export function ScrollArea({ as: Tag = "div", className, children, outerRef, ...rest }: HTMLAttributes<HTMLElement> & {
  as?: "div" | "ul";
  children: ReactNode;
  /** The box itself, for a caller that needs it too. */
  outerRef?: RefObject<HTMLElement | null>;
}) {
  const own = useRef<HTMLElement>(null);
  const ref = outerRef ?? own;
  // Content changes with every render, so the fade is measured after each.
  useLayoutEffect(() => markFade(ref.current, "y"));
  useEffect(() => {
    const el = ref.current;
    if (!el || typeof ResizeObserver !== "function") return;
    // Up to its limit the box grows with its content; past it, the content alone does.
    const observer = new ResizeObserver(() => markFade(el, "y"));
    observer.observe(el);
    for (const child of el.children) observer.observe(child);
    return () => observer.disconnect();
  }, [ref]);
  return (
    <Tag
      ref={ref as RefObject<HTMLDivElement & HTMLUListElement>}
      className={cx("ds-scroll-area", className)}
      onScroll={event => markFade(event.currentTarget, "y")}
      {...rest}
    >
      {children}
    </Tag>
  );
}
