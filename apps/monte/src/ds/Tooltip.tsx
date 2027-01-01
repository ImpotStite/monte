import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { KeyCombo } from "./Status.tsx";
import "./Tooltip.css";

/** How long a pointer rests on something before its tooltip shows. */
const DELAY = 700;
/** Moving to a neighbour within this time shows its tooltip at once. */
const WARM = 500;
const GAP = 6;
const EDGE = 8;
const ID = "ds-tooltip";

/** Points the element's description at the bubble while it shows, and puts its own back after. */
function describe(el: HTMLElement) {
  const own = el.getAttribute("aria-describedby");
  if (own?.split(" ").includes(ID)) return;
  el.dataset.tipDescribedby = own ?? "";
  el.setAttribute("aria-describedby", own ? `${own} ${ID}` : ID);
}
function undescribe(el: HTMLElement | null) {
  if (!el || el.dataset.tipDescribedby == null) return;
  const own = el.dataset.tipDescribedby;
  delete el.dataset.tipDescribedby;
  if (own) el.setAttribute("aria-describedby", own);
  else el.removeAttribute("aria-describedby");
}

interface Tip { text: string; keys?: string; x: number; y: number; below: boolean; instant: boolean }

/**
 * One tooltip for the whole app. Any element with `data-tip` gets it: on a
 * resting mouse pointer after a short delay, or on keyboard focus at once.
 * Once one tooltip has shown, its neighbours show without waiting, so running
 * along a toolbar reads every label. It sits above its element unless there is
 * no room, and never leaves the viewport. Touch never shows it: anything with
 * a tooltip must also make sense without one.
 *
 * While it shows, the element is described by it, so a screen reader reads
 * the tip of whatever has focus.
 */
export function TooltipLayer() {
  const [tip, setTip] = useState<Tip | null>(null);
  const bubble = useRef<HTMLDivElement>(null);
  const timer = useRef<number | undefined>(undefined);
  const target = useRef<HTMLElement | null>(null);
  const closedAt = useRef(0);

  useEffect(() => {
    const show = (el: HTMLElement, instant: boolean) => {
      const text = el.dataset.tip;
      const keys = el.dataset.kbd;
      if (!text || !el.isConnected) return;
      const box = el.getBoundingClientRect();
      const below = box.top < 40;
      describe(el);
      setTip({ text, keys, x: box.left + box.width / 2, y: below ? box.bottom + GAP : box.top - GAP, below, instant });
    };
    const hide = () => {
      window.clearTimeout(timer.current);
      if (target.current) closedAt.current = performance.now();
      undescribe(target.current);
      target.current = null;
      setTip(null);
    };
    const arm = (el: HTMLElement, viaKeyboard: boolean) => {
      if (target.current === el) return;
      window.clearTimeout(timer.current);
      const warm = target.current != null || performance.now() - closedAt.current < WARM;
      undescribe(target.current);
      target.current = el;
      if (viaKeyboard || warm) show(el, true);
      else {
        setTip(null);
        timer.current = window.setTimeout(() => show(el, false), DELAY);
      }
    };

    const onOver = (event: PointerEvent) => {
      if (event.pointerType !== "mouse") return;
      const el = (event.target as Element | null)?.closest?.<HTMLElement>("[data-tip]");
      if (el) arm(el, false);
      else if (target.current) hide();
    };
    const onFocus = (event: FocusEvent) => {
      const el = (event.target as Element | null)?.closest?.<HTMLElement>("[data-tip]");
      if (el && el.matches(":focus-visible")) arm(el, true);
    };
    const onBlur = () => { if (target.current && !target.current.contains(document.activeElement)) hide(); };
    const onKey = (event: KeyboardEvent) => { if (event.key === "Escape") hide(); };
    const onLeave = (event: PointerEvent) => { if (!event.relatedTarget) hide(); };

    document.addEventListener("pointerover", onOver);
    document.addEventListener("pointerdown", hide, true);
    document.addEventListener("pointerleave", onLeave);
    document.addEventListener("focusin", onFocus);
    document.addEventListener("focusout", onBlur);
    document.addEventListener("keydown", onKey);
    window.addEventListener("scroll", hide, true);
    window.addEventListener("blur", hide);
    return () => {
      window.clearTimeout(timer.current);
      undescribe(target.current);
      document.removeEventListener("pointerover", onOver);
      document.removeEventListener("pointerdown", hide, true);
      document.removeEventListener("pointerleave", onLeave);
      document.removeEventListener("focusin", onFocus);
      document.removeEventListener("focusout", onBlur);
      document.removeEventListener("keydown", onKey);
      window.removeEventListener("scroll", hide, true);
      window.removeEventListener("blur", hide);
    };
  }, []);

  // Measured at the left edge, where it has all the width it wants, then
  // centred on its element and clamped to the viewport, before it is painted.
  // Placed at its element first, near the right edge it would wrap to the
  // little room left there.
  useLayoutEffect(() => {
    const el = bubble.current;
    if (!el || !tip) return;
    const width = el.offsetWidth;
    const left = Math.min(Math.max(EDGE, tip.x - width / 2), window.innerWidth - width - EDGE);
    el.style.left = `${left}px`;
  }, [tip]);

  if (!tip) return null;
  return createPortal(
    <div
      ref={bubble}
      id={ID}
      className="ds-tooltip"
      role="tooltip"
      data-side={tip.below ? "below" : "above"}
      data-instant={tip.instant || undefined}
      style={{ top: tip.y, left: 0 }}
    >
      {tip.text}
      {tip.keys ? <KeyCombo keys={tip.keys} className="ds-tooltip__keys" /> : null}
    </div>,
    document.body,
  );
}
