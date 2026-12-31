/**
 * Marks which ends of a scrolling element have more to see, for a fade in
 * CSS: `data-fade` is "start", "end", "both" or absent.
 */
export function markFade(el: HTMLElement | null, axis: "x" | "y") {
  if (!el) return;
  const max = axis === "x" ? el.scrollWidth - el.clientWidth : el.scrollHeight - el.clientHeight;
  const at = axis === "x" ? el.scrollLeft : el.scrollTop;
  const start = max > 1 && at > 1;
  const end = max > 1 && at < max - 1;
  const fade = start && end ? "both" : start ? "start" : end ? "end" : null;
  // Measured on every render, so it is only written when it changes.
  if ((el.dataset.fade ?? null) === fade) return;
  if (fade) el.dataset.fade = fade;
  else delete el.dataset.fade;
}
