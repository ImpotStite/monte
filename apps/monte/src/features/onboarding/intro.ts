// When the introduction opens, kept apart from it so the console loads the
// introduction itself only when it is shown.

import type { Route } from "../../app/router.ts";
import type { DesktopStatus } from "../connection/desktop.ts";
import type { Prefs } from "../../lib/prefs.ts";

export type IntroKey = "introDone" | "tunnelIntroDone";
export type IntroScreen = "checking" | number | null;

/** Only the main desktop window needs a decision from the local server.
 * A saved Settings destination must reload directly into its editor. */
export function initialIntro(route: Route, desktop: boolean, secondary: boolean): IntroScreen {
  if (secondary || route.page === "drawer" || route.page === "watch") return null;
  const resume = readResumeStep();
  if (resume !== null) return resume;
  if (!desktop || (route.page === "settings" && route.tab === "connection")) return null;
  return "checking";
}

/** Direct and SSH launches share preferences, but each has its own first start. */
export function desktopIntro(
  desktop: DesktopStatus, prefs: Pick<Prefs, IntroKey>,
) {
  const key: IntroKey = desktop.direct ? "introDone" : "tunnelIntroDone";
  if (!prefs[key]) return { key, step: 0 };
  return { key, step: desktop.status.phase.toLowerCase() === "unset" ? 1 : null };
}

const INTRO_EVENT = "monte:intro";

/** The native Connection menu still sends the original Connect step number.
 * Only the explicit introduction action in General should replay the tour. */
export function listenForSetup(open: (target: "connection" | "introduction") => void) {
  const receive = (event: Event) => open((event as CustomEvent).detail === 1 ? "connection" : "introduction");
  window.addEventListener(INTRO_EVENT, receive);
  return () => window.removeEventListener(INTRO_EVENT, receive);
}

/** Asks the console to show the introduction again (from Settings). */
export function showIntro() {
  window.dispatchEvent(new Event(INTRO_EVENT));
}

// Record the active introduction before any save or generation change can
// reload the page. A new generation must verify its own connection before
// proceeding, even if the previous one had already reached the later steps.
const RESUME_KEY = "monte.connect";

export function rememberIntro(step: number | null) {
  try {
    if (step === null) sessionStorage.removeItem(RESUME_KEY);
    else sessionStorage.setItem(RESUME_KEY, step === 0 ? "0" : "1");
  } catch { /* The desktop startup check still runs without storage. */ }
}

function readResumeStep() {
  try {
    const saved = sessionStorage.getItem(RESUME_KEY);
    return saved === "1" ? 1 : saved === "0" ? 0 : null;
  } catch { return null; }
}
