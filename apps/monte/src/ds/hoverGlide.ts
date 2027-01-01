import { useRef, type PointerEvent } from "react";

/**
 * One highlight for a list of links: it appears under the first one pointed
 * at and glides to the next, so the eye follows a single thing. Put `box` on
 * the positioned parent and `glide` on an empty, absolutely placed child. It
 * draws nothing under the link that is already current, which has its own.
 */
export function useHoverGlide(link: string, current: string) {
  const glide = useRef<HTMLSpanElement>(null);
  const hide = () => { if (glide.current) glide.current.dataset.on = "false"; };
  const box = {
    onPointerOver: (event: PointerEvent<HTMLElement>) => {
      const mark = glide.current;
      const over = (event.target as Element).closest<HTMLElement>(link);
      if (!mark || event.pointerType === "touch") return;
      if (!over || over.matches(current)) { hide(); return; }
      const from = event.currentTarget.getBoundingClientRect();
      const to = over.getBoundingClientRect();
      // Coming from nowhere, it appears in place instead of flying in.
      const still = mark.dataset.on !== "true";
      if (still) mark.style.transition = "opacity var(--duration-fast) var(--ease-out)";
      mark.style.transform = `translate(${to.left - from.left}px, ${to.top - from.top}px)`;
      mark.style.width = `${to.width}px`;
      mark.style.height = `${to.height}px`;
      mark.dataset.on = "true";
      if (still) { void mark.offsetWidth; mark.style.transition = ""; }
    },
    onPointerLeave: hide,
    // The links move under it as the list scrolls.
    onScrollCapture: hide,
    onClick: hide,
  };
  return { glide, box };
}
