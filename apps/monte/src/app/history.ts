// Back and forward through the console's own pages, as the arrows in the top
// bar and ⌘[ ⌘] do. Each history entry is numbered as it is made, so the
// arrows know whether there is anywhere to go: the browser does not say.

import { useSyncExternalStore } from "react";

let at = 0;
let furthest = 0;
const listeners = new Set<() => void>();

function stamp() {
  const index = (window.history.state as { index?: unknown } | null)?.index;
  if (typeof index === "number") {
    at = index;
  } else {
    // A new entry: one past where we were, and nothing forward of it any more.
    at += 1;
    furthest = at;
    window.history.replaceState({ ...(window.history.state ?? {}), index: at }, "");
  }
  furthest = Math.max(furthest, at);
  listeners.forEach(listener => listener());
}

let started = false;
function start() {
  if (started || typeof window === "undefined") return;
  started = true;
  const index = (window.history.state as { index?: unknown } | null)?.index;
  if (typeof index === "number") {
    at = index;
    furthest = index;
  } else {
    window.history.replaceState({ ...(window.history.state ?? {}), index: 0 }, "");
  }
  window.addEventListener("hashchange", stamp);
  window.addEventListener("popstate", stamp);
}

export const goBack = () => { if (at > 0) window.history.back(); };
export const goForward = () => { if (at < furthest) window.history.forward(); };

/** Whether there is a page to go back to, and one to go forward to. */
export function useHistoryReach(): { back: boolean; forward: boolean } {
  start();
  const key = useSyncExternalStore(
    listener => { listeners.add(listener); return () => listeners.delete(listener); },
    () => `${at}:${furthest}`,
  );
  const [now, last] = key.split(":").map(Number);
  return { back: now > 0, forward: now < last };
}
