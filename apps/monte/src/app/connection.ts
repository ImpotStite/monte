import { focusMain, isSecondaryWindow } from "../lib/desktop.ts";
import { navigate, routeHref } from "./router.ts";

export function openConnectionSettings() {
  const route = { page: "settings", tab: "connection" } as const;
  if (isSecondaryWindow) focusMain(routeHref(route));
  else navigate(route);
}

// The connection banner and the empty fleet check can reopen the stream owned by App.
export const connectionActions = {
  retryNow: () => {},
};
