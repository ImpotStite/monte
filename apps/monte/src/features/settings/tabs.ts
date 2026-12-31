import type { SettingsTab } from "../../app/router.ts";
import { isDesktop } from "../../lib/desktop.ts";

export const SETTINGS_TABS: { value: SettingsTab; label: string }[] = [
  { value: "general", label: "General" },
  { value: "appearance", label: "Appearance" },
  { value: "keyboard", label: "Keyboard" },
  { value: "views", label: "Views" },
  ...(isDesktop ? [{ value: "desktop" as const, label: "Desktop" }] : []),
  { value: "connection", label: "Connection" },
];

/** The tab an address asks for; Desktop is only in the desktop app. */
export const settingsTab = (requested: SettingsTab = "general") => (requested === "desktop" && !isDesktop ? "general" : requested);
