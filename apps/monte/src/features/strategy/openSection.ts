import { prefersReducedMotion } from "../../ds/motion.ts";
import { setPref, state, type StrategyTab } from "../../lib/store.ts";

/** Reveal the tab strip below the sticky strategy header, even when it wraps. */
export function openSection(tab: StrategyTab, { focusMode = false } = {}) {
  const panel = document.getElementById("strategy-section");
  setPref("strategyTab", tab);
  requestAnimationFrame(() => {
    if (!panel?.isConnected || state.prefs.strategyTab !== tab) return;
    const page = panel.closest<HTMLElement>(".frame__page");
    const tabs = panel.closest(".strategy__sections");
    if (!page || !tabs) return;

    // scrollIntoView can move the enclosing sheet too, taking the top bar with it.
    // The page clamps the target to the new tab's actual scroll range.
    const header = page.querySelector<HTMLElement>(".ds-page-header");
    const viewport = page.getBoundingClientRect();
    let top = page.scrollTop + tabs.getBoundingClientRect().top - viewport.top - (header?.offsetHeight ?? 0);
    // Mode can be moved below the limits. Keep the focused option in view even then.
    const options = focusMode ? panel.querySelector(".mode-options") : null;
    const mode = options?.querySelector<HTMLElement>('[aria-checked="true"]') ?? options?.querySelector<HTMLElement>('[role="radio"]');
    if (mode) top = Math.max(top, page.scrollTop + mode.getBoundingClientRect().bottom - viewport.bottom);
    page.scrollTo({ top, behavior: prefersReducedMotion() ? "instant" : "smooth" });
    (mode ?? panel).focus({ preventScroll: true });
  });
}
