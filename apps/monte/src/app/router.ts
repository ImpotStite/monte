// Hash routes, so the console works from any static host and inside a
// desktop shell: #/overview, #/strategy/<id>, #/markets, #/simulations,
// #/simulations/<case>, #/settings, #/settings/connection. What a page shows
// rides along as query parameters (#/overview?columns=risk&show=all), so a
// link opens the same view for whoever follows it.

import { useSyncExternalStore } from "react";

const SETTINGS_TABS = ["general", "appearance", "keyboard", "views", "desktop", "connection"] as const;
export type SettingsTab = typeof SETTINGS_TABS[number];

export type Route =
  | { page: "overview" }
  | { page: "markets" }
  | { page: "settings"; tab?: SettingsTab }
  | { page: "strategy"; id: string }
  /** Simulation results: every case, or one (`id`). */
  | { page: "simulations"; id?: string }
  /** The fleet in a few lines, for a small window kept above the others. */
  | { page: "watch" }
  /** A small monte on a screen edge, folded to a tab or opened into a panel. */
  | { page: "drawer" };

function splitHash(hash: string): { path: string; query: string } {
  const text = hash.replace(/^#\/?/, "");
  const mark = text.indexOf("?");
  return mark < 0 ? { path: text, query: "" } : { path: text.slice(0, mark), query: text.slice(mark + 1) };
}

export function parseRoute(hash: string): Route {
  const parts = splitHash(hash).path.split("/");
  if (parts[0] === "markets") return { page: "markets" };
  if (parts[0] === "settings") {
    const tab = SETTINGS_TABS.find(name => name === parts[1]);
    return tab && tab !== "general" ? { page: "settings", tab } : { page: "settings" };
  }
  if (parts[0] === "watch") return { page: "watch" };
  if (parts[0] === "drawer") return { page: "drawer" };
  if (parts[0] === "simulations") return parts[1] ? { page: "simulations", id: decodeURIComponent(parts.slice(1).join("/")) } : { page: "simulations" };
  if (parts[0] === "strategy" && parts[1]) return { page: "strategy", id: decodeURIComponent(parts.slice(1).join("/")) };
  return { page: "overview" };
}

/** The view parameters of a hash: `#/overview?columns=risk` → columns=risk. */
export function hashParams(hash: string): URLSearchParams {
  return new URLSearchParams(splitHash(hash).query);
}

/**
 * The view parameters a page has now, set by urlState: links and navigation
 * carry them, so a page opens as it was left and Back finds each view as it
 * was, filters included.
 */
let paramsNow: ((route: Route) => URLSearchParams) | null = null;
export function provideParams(provider: (route: Route) => URLSearchParams) {
  paramsNow = provider;
}

export function routeHref(route: Route, params: URLSearchParams | undefined = paramsNow?.(route)): string {
  const path = route.page === "strategy" ? `#/strategy/${encodeURIComponent(route.id)}`
    : route.page === "simulations" && route.id ? `#/simulations/${encodeURIComponent(route.id)}`
    : route.page === "settings" && route.tab && route.tab !== "general" ? `#/settings/${route.tab}`
    : `#/${route.page}`;
  // Commas stay readable: they are safe in a query and lists of markets use them.
  const query = params?.toString().replace(/%2C/gi, ",");
  return query ? `${path}?${query}` : path;
}

export function navigate(route: Route) {
  const href = routeHref(route);
  if (splitHash(window.location.hash).path !== splitHash(href).path) window.location.hash = href;
}

/**
 * Rewrites the view parameters of the current page in place: no new history
 * entry, no hashchange, so following a choice in the URL never navigates.
 */
export function replaceParams(params: URLSearchParams) {
  const route = parseRoute(window.location.hash);
  const href = routeHref(route, params);
  if (window.location.hash !== href) window.history.replaceState(window.history.state, "", href);
}

function subscribe(listener: () => void) {
  window.addEventListener("hashchange", listener);
  return () => window.removeEventListener("hashchange", listener);
}

/** The current hash, re-rendering on navigation. */
export function useHash(): string {
  return useSyncExternalStore(subscribe, () => window.location.hash);
}

export function useRoute(): Route {
  return parseRoute(useHash());
}
