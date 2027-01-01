// What the console says while it is not on screen: the tab title and icon
// carry the worst open alert, and, if the operator turned them on, desktop
// notifications announce new critical alerts and a lost connection.
//
// This runs from the store's alert recount, not from React: a background
// tab gets no animation frames, so a redraw would wait for the operator to
// come back, which is exactly when the signal is no longer needed.

import * as desktop from "../lib/desktop.ts";
import * as f from "../lib/format.ts";
import { quoteOf } from "../lib/market.ts";
import { alertIdentity, dataFrozen, notConnected, openAlerts, severityOf, state, tradedInstruments } from "../lib/store.ts";
import type { Alert } from "../lib/types.ts";
import { GLYPH_PATH, GLYPH_VIEWBOX } from "./BrandMark.tsx";
import { openAlert } from "../features/strategy/openAlert.ts";

const BASE = "monte";

/** How long the data must stay frozen before a notification says so. */
const LOST_NOTICE_MS = 10_000;

const DOT = { critical: "#f25555", warning: "#f7c35f", frozen: "#8b8d98" } as const;
type Dot = keyof typeof DOT | null;

function icon(dot: Dot): string {
  const mark = `<path fill-rule="evenodd" clip-rule="evenodd" d="${GLYPH_PATH}"/>`;
  const badge = dot ? `<circle cx="206" cy="222" r="58" fill="${DOT[dot]}" stroke="#000" stroke-opacity=".35" stroke-width="10"/>` : "";
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${GLYPH_VIEWBOX}"><style>path{fill:#fff}@media (prefers-color-scheme: light){path{fill:#000}}</style>${mark}${badge}</svg>`;
  return `data:image/svg+xml,${encodeURIComponent(svg)}`;
}

let shownTitle = "";
let shownDot: Dot | undefined;
let iconLink: HTMLLinkElement | null = null;

/** What the console knows of its backend, as far as the tab is concerned. */
export type Link = "ok" | "frozen" | "unreached" | "degraded";

/**
 * Whether the fleet's health can be told at all: not while the data is frozen
 * or has never arrived, when every colour on screen is only the last one
 * known. A backend that lost just its market data still reports its
 * strategies, so their health stays known.
 */
export function healthUnknown(): boolean {
  return notConnected() || (dataFrozen() && state.connection.state !== "degraded");
}

/** The title and icon for the fleet as it stands. Exported for tests. */
export function tabState(open: Alert[], link: Link, page: string | null = null): { title: string; dot: Dot } {
  // The page the tab is on, for the browser's history and tab list; the menu bar item leaves it out.
  const base = page ? `${page} · ${BASE}` : BASE;
  if (link === "unreached") return { title: `Not connected · ${base}`, dot: "frozen" };
  if (link === "frozen") return { title: `Disconnected · ${base}`, dot: "frozen" };
  // The backend is up but lost its market data: every number is stale, which outranks any one alert.
  if (link === "degraded") return { title: `Backend degraded · ${base}`, dot: "warning" };
  const critical = open.filter(alert => alert.severity === "critical").length;
  const warning = open.length - critical;
  // Alerts, not strategies (the top bar counts strategies), so it says so.
  if (critical) return { title: `${critical} critical ${f.plural(critical, "alert")} · ${base}`, dot: "critical" };
  if (warning) return { title: `${warning} ${f.plural(warning, "warning")} · ${base}`, dot: "warning" };
  return { title: base, dot: null };
}

/** The page on screen, named in the tab's title. */
let pageName: string | null = null;

/** Called on each route change: names the page in the title right away. */
export function setPageName(name: string | null) {
  if (name === pageName) return;
  pageName = name;
  updateTabSignal();
}

function updateTab(open: Alert[], link: Link) {
  const next = tabState(open, link, pageName);
  if (next.title !== shownTitle) {
    document.title = next.title;
    shownTitle = next.title;
  }
  if (next.dot !== shownDot) {
    iconLink ??= document.querySelector<HTMLLinkElement>('link[rel="icon"]');
    if (iconLink) iconLink.href = next.dot ? icon(next.dot) : "/mark.svg";
    shownDot = next.dot;
  }
}

// ---------- notifications ----------

/** Critical alerts already announced, or present when the console opened. */
const announced = new Set<string>();
let seeded = false;
let frozenSince: number | null = null;
let lostAnnounced = false;

function canNotify(): boolean {
  // Only the main window speaks, or every open window would repeat it.
  if (desktop.isDesktop) return state.prefs.notify && !desktop.isSecondaryWindow;
  return state.prefs.notify && typeof Notification !== "undefined" && Notification.permission === "granted";
}

function notify(title: string, body: string, tag: string, alert?: Alert) {
  if (desktop.isDesktop) {
    desktop.notify(title, body);
    return;
  }
  try {
    const notice = new Notification(title, { body, tag, icon: "/mark.svg" });
    notice.onclick = () => {
      window.focus();
      if (alert) openAlert(alert);
      notice.close();
    };
  } catch {
    // Some browsers only allow notifications from a service worker.
  }
}

function updateNotifications(open: Alert[], frozen: boolean) {
  // Criticals, and the few warnings marked as news (a strategy acting by itself).
  const critical = open.filter(alert => alert.severity === "critical" || alert.notify);
  // What was already wrong when the console opened is on screen; only news is announced.
  if (!seeded) {
    if (state.strategies.size === 0) return;
    for (const alert of critical) announced.add(alertIdentity(alert));
    seeded = true;
    return;
  }
  const away = !document.hasFocus();
  if (frozen) {
    frozenSince ??= Date.now();
    if (!lostAnnounced && Date.now() - frozenSince >= LOST_NOTICE_MS) {
      lostAnnounced = true;
      if (away && canNotify()) notify("monte lost the backend", "Strategy data has stopped updating.", "monte-connection");
    }
    // Frozen data raises nothing new: whatever it shows is not news.
    return;
  }
  frozenSince = null;
  lostAnnounced = false;
  const active = new Set(critical.map(alertIdentity));
  for (const key of announced) if (!active.has(key)) announced.delete(key);
  for (const alert of critical) {
    if (announced.has(alertIdentity(alert))) continue;
    announced.add(alertIdentity(alert));
    if (away && canNotify()) notify(`${alert.title} · ${f.strategyName(alert.strategyId)}`, alert.detail, alert.key, alert);
  }
}

/** Brings the tab and notifications up to date; cheap enough to run on every recount. */
export function updateTabSignal() {
  const open = openAlerts();
  const frozen = dataFrozen();
  const link: Link = notConnected() ? "unreached" : frozen ? "frozen" : state.connection.backendDegraded ? "degraded" : "ok";
  updateTab(open, link);
  updateNotifications(open, frozen);
  if (desktop.isDesktop) updateDesktop(open, link);
}

/** The menu bar item and Dock badge: the tab's signal, plus a line per strategy. */
function updateDesktop(open: Alert[], link: Link) {
  const { title, dot } = tabState(open, link);
  const strategies = Array.from(state.strategies.values()).map(strategy => {
    const pnl = f.finite(strategy.pnl);
    return {
      id: strategy.strategy_id,
      name: f.strategyName(strategy.strategy_id),
      severity: severityOf(strategy.strategy_id),
      pnl: pnl == null ? "—" : `${pnl > 0 ? "+" : ""}${f.money(pnl, quoteOf(tradedInstruments(strategy)))}`,
    };
  });
  desktop.signal({ headline: title.replace(new RegExp(` · ${BASE}$`), "") || "All clear", dot, open: open.length, strategies });
}

/** Asks the browser for permission; resolves to whether notifications can now be shown. */
export async function enableNotifications(): Promise<boolean> {
  // In the app, macOS asks the first time one is shown.
  if (desktop.isDesktop) return true;
  if (typeof Notification === "undefined") return false;
  const permission = Notification.permission === "default" ? await Notification.requestPermission() : Notification.permission;
  return permission === "granted";
}
