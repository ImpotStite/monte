// Views in windows of their own, in the desktop app: a strategy or a book on
// another screen while the main window stays where it was.

import { isDesktop, openWindow } from "../lib/desktop.ts";
import * as f from "../lib/format.ts";
import { parseRoute, routeHref, type Route } from "./router.ts";

export const canPopOut = isDesktop;

function title(route: Route): string {
  if (route.page === "strategy") return f.strategyName(route.id);
  if (route.page === "watch") return "Watch";
  if (route.page === "drawer") return "Drawer";
  return route.page === "markets" ? "Instruments" : "Overview";
}

/** Opens a route, with the view choices it has now, in a new window. */
export function popOut(route: Route = parseRoute(window.location.hash)) {
  openWindow(routeHref(route), title(route));
}

/** Opens one market's book alone in a new window. */
export function popOutMarket(instrument: string) {
  openWindow(`#/markets?markets=${encodeURIComponent(instrument)}`, instrument);
}
