// Desktop notifications on and off, from the command menu or Settings: on
// asks the browser for permission. Native delivery is verified by a test.

import type { ToastFn } from "../ds/index.ts";
import { isDesktop, notify } from "../lib/desktop.ts";
import { setPref, state } from "../lib/store.ts";
import { enableNotifications } from "./tabSignal.ts";

export async function toggleNotifications(toast: ToastFn) {
  if (state.prefs.notify) {
    setPref("notify", false);
    toast("Notifications off", "info");
    return;
  }
  const granted = await enableNotifications().catch(() => false);
  setPref("notify", granted);
  toast(isDesktop ? "Notifications requested. Test delivery in Settings." : granted
    ? `Notifications on: new critical alerts and a lost connection, while ${isDesktop ? "monte" : "this tab"} is not in front`
    : "The browser blocked notifications for this page; allow them in its site settings", granted ? "ok" : "error");
}

export function notificationDetail(enabled: boolean) {
  if (isDesktop) return enabled ? "Requested. Test delivery and check system permissions." : "Off. System permission is checked on delivery.";
  if (typeof Notification === "undefined") return "Notifications unavailable in this browser.";
  if (Notification.permission === "denied") return "Blocked. Allow notifications in site settings.";
  return enabled && Notification.permission === "granted" ? "Permission granted." : "Off. Enabling requests permission.";
}

export async function testNotification(toast: ToastFn) {
  const title = "monte · test notification";
  const body = "Test only. No strategy needs attention for this message.";
  try {
    if (isDesktop) {
      if (!await notify(title, body)) throw new Error();
    } else {
      new Notification(title, { body });
    }
    toast("Test submitted. If nothing appears, check notification permissions.", "info");
  } catch { toast("Test failed. Check notification permissions.", "error"); }
}
