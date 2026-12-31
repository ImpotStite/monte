// What the desktop app adds to the console: notifications from the system,
// the menu bar item and Dock badge, and views in windows of their own. The
// app serves the console itself and marks the page with a meta tag; in a
// browser the tag is absent and every call here does nothing, so the views
// call these without asking where they run.
//
// The calls go to the app's local server on the page's own origin (the app
// refuses them from any other page), not through a script bridge, so the
// console needs no desktop library.

/** Whether the console runs inside the desktop app. */
export const isDesktop = typeof document !== "undefined" && document.querySelector('meta[name="monte-desktop"]') != null;

/** Page generation and persistent partition for data tied to a destination. */
export const [generation, sourceKey] = isDesktop
  ? (document.querySelector<HTMLMetaElement>('meta[name="monte-source"]')?.content ?? "").split(":")
  : ["", typeof __MONTE__ === "undefined" ? "test" : __MONTE__.backendLabel];
declare const __MONTE__: { backendLabel: string };

/** Views in secondary windows do not save preferences. */
export const isSecondaryWindow = isDesktop && new URLSearchParams(window.location.search).has("window");

function post(path: string, body: unknown) {
  if (!isDesktop) return;
  void fetch(`/__desktop/${path}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }).catch(() => {
    // The app is quitting or restarting its server; the next update resends everything.
  });
}

/** A system notification; clicking it brings the app forward, on whatever view it was left. */
export async function notify(title: string, body: string): Promise<boolean> {
  if (!isDesktop) return false;
  try {
    const response = await fetch("/__desktop/notify", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ title, body }), signal: AbortSignal.timeout(5000),
    });
    return response.ok && (await response.json()).submitted === true;
  } catch { return false; }
}

export type SignalDot = "critical" | "warning" | "frozen" | null;

export interface StrategyLine {
  id: string;
  name: string;
  severity: "critical" | "warning" | "ok";
  /** Ready to show: "+12.3 USDC". */
  pnl: string;
}

export interface Signal {
  /** The same words as the tab title: "2 critical alerts", "Disconnected"… */
  headline: string;
  dot: SignalDot;
  /** Open alerts, for the Dock badge. */
  open: number;
  strategies: StrategyLine[];
}

let lastSignal = "";
let lastUrgent = "";
let latest: Signal | null = null;
let pending: ReturnType<typeof setTimeout> | null = null;
const SIGNAL_EVERY_MS = 1000;

function sendLatest() {
  pending = null;
  if (!latest) return;
  const text = JSON.stringify(latest);
  lastUrgent = urgency(latest);
  if (text === lastSignal) return;
  lastSignal = text;
  post("signal", latest);
}

const urgency = (signal: Signal) => `${signal.headline}|${signal.dot}|${signal.open}`;

/**
 * Updates the menu bar item and the Dock badge; sends only what changed. A
 * new headline, dot or count goes at once; figures in the menu that move
 * every tick go at most once a second, as each send rebuilds the native menu.
 */
export function signal(next: Signal) {
  if (!isDesktop || isSecondaryWindow) return;
  latest = next;
  if (urgency(next) !== lastUrgent) {
    if (pending) clearTimeout(pending);
    sendLatest();
  } else {
    pending ??= setTimeout(sendLatest, SIGNAL_EVERY_MS);
  }
}

/** Brings the main window forward on `hash`, from another window. */
export function focusMain(hash: string) {
  post("focus", { hash });
}

/** Opens the watch window, or closes it if it is open. */
export function toggleWatch() {
  post("watch", {});
}

/** Opens the drawer on its screen edge, or closes it. */
export function toggleDrawer() {
  post("drawer/toggle", {});
}

export interface Box { x: number; y: number; w: number; h: number }

/**
 * The usable area of every screen, the camera notch of each (null where
 * there is none) and the drawer window's frame, in screen points.
 */
export async function drawerGeometry(): Promise<{ screens: Box[]; notches?: (Box | null)[]; frame: Box } | null> {
  if (!isDesktop) return null;
  try {
    const response = await fetch("/__desktop/drawer", { cache: "no-store" });
    const body = await response.json();
    return body && Array.isArray(body.screens) && body.screens.length ? body : null;
  } catch {
    return null;
  }
}

/**
 * Moves and sizes the drawer window. Resolves once the window has moved, so
 * a caller sending one frame at a time never queues stale ones.
 */
export async function placeDrawer(frame: Box, options: { animate?: boolean; show?: boolean; shadow?: boolean } = {}): Promise<void> {
  if (!isDesktop) return;
  try {
    const body = { ...frame, animate: !!options.animate, show: !!options.show, ...(options.shadow == null ? {} : { shadow: options.shadow }) };
    await fetch("/__desktop/drawer", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  } catch {
    // The app is going away; nothing to move.
  }
}

/** Opens `hash` (a route such as `#/strategy/x`) in a window of its own. */
export function openWindow(hash: string, title: string) {
  post("window", { hash, title });
}
