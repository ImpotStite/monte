import { useLayoutEffect, useRef, type ReactNode } from "react";
import "./Page.css";

/** The height a page's header folds to once the page is scrolled. */
const FOLDED_PX = 60;
/** How much smaller the title gets, folded. */
const TITLE_FOLD = 0.3;

function scrollParent(el: HTMLElement): HTMLElement | null {
  for (let node = el.parentElement; node; node = node.parentElement) {
    const { overflowY } = getComputedStyle(node);
    if (overflowY === "auto" || overflowY === "scroll") return node;
  }
  return null;
}

/**
 * Folds the header as the page scrolls under it: the header sticks with only
 * its last FOLDED_PX showing, the title shrinks into that band and the
 * subtitle fades away. Tied to the scroll, not timed, so it follows the
 * finger and stops where the page stops. Written as CSS variables in one
 * frame per scroll, never through a render.
 */
function useFold(compact: boolean | undefined) {
  const ref = useRef<HTMLElement>(null);
  useLayoutEffect(() => {
    const header = ref.current;
    const scroller = header && scrollParent(header);
    if (!header || !scroller) return;
    const title = header.querySelector<HTMLElement>(".ds-page-header__title");
    let lift = 0;
    let start = 0;
    let frame = 0;
    const measure = () => {
      // Measured unfolded: the fold's own transforms do not change layout.
      const height = header.offsetHeight;
      lift = compact ? 0 : Math.max(0, height - FOLDED_PX);
      start = header.offsetTop - (scroller.firstElementChild as HTMLElement | null ?? header).offsetTop;
      header.style.setProperty("--fold-lift", `${lift}px`);
      if (title && !compact) {
        const top = title.offsetTop;
        const tall = title.offsetHeight;
        // The folded title sits centred in the band left showing.
        const shift = height - FOLDED_PX / 2 - (tall * (1 - TITLE_FOLD)) / 2 - top;
        header.style.setProperty("--fold-shift", `${Math.max(0, shift)}px`);
      }
      update();
    };
    const update = () => {
      frame = 0;
      const travel = start + lift;
      const progress = travel > 0 ? Math.min(1, Math.max(0, scroller.scrollTop / travel)) : scroller.scrollTop > 0 ? 1 : 0;
      header.style.setProperty("--fold", progress.toFixed(3));
      header.classList.toggle("is-folding", progress > 0);
      header.classList.toggle("is-folded", progress >= 0.98);
    };
    const onScroll = () => { if (!frame) frame = requestAnimationFrame(update); };
    measure();
    scroller.addEventListener("scroll", onScroll, { passive: true });
    const observer = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => {
      // Only when unfolded: folded, the header's height is the same, its parts are just drawn elsewhere.
      measure();
    });
    observer?.observe(header);
    return () => {
      scroller.removeEventListener("scroll", onScroll);
      observer?.disconnect();
      if (frame) cancelAnimationFrame(frame);
    };
  }, [compact]);
  return ref;
}

/**
 * A page's title, with what it is (subtitle), where it sits (eyebrow) and
 * what can be done (actions). Compact: one line, title and subtitle side by
 * side, for pages whose content should start high (a strategy).
 */
export function PageHeader({ eyebrow, title, subtitle, actions, compact }: {
  eyebrow?: ReactNode;
  compact?: boolean;
  title: ReactNode;
  subtitle?: ReactNode;
  actions?: ReactNode;
}) {
  const ref = useFold(compact);
  return (
    <header ref={ref} className={compact ? "ds-page-header ds-page-header--compact" : "ds-page-header"}>
      <div className="ds-page-header__titles">
        {eyebrow ? <div className="ds-page-header__eyebrow">{eyebrow}</div> : null}
        <h1 className="ds-page-header__title">{title}</h1>
        {subtitle ? <div className="ds-page-header__subtitle">{subtitle}</div> : null}
      </div>
      {actions ? <div className="ds-page-header__actions">{actions}</div> : null}
    </header>
  );
}

/** A small heading over a group of things: a list, a set of settings, a menu. */
export function SectionLabel({ as: Tag = "div", className, children }: { as?: "div" | "h2" | "h3"; className?: string; children: ReactNode }) {
  return <Tag className={className ? `ds-section-label ${className}` : "ds-section-label"}>{children}</Tag>;
}

export function Stack({ gap = 4, children }: { gap?: 2 | 3 | 4 | 5 | 6 | 8; children: ReactNode }) {
  return <div className="ds-stack" style={{ ["--stack-gap" as string]: `var(--space-${gap})` }}>{children}</div>;
}
