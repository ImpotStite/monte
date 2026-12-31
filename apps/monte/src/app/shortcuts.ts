/*
 * Every keyboard shortcut in the console. Rules they keep:
 *
 * - One meaning per key across pages where it can: 1-4 pick the page's views,
 *   [ and ] step through them, + and - change book levels, Esc goes back.
 * - No single key changes what a strategy does. Mode, limits and the
 *   high-water reset open their control, which asks to confirm as it does
 *   for the mouse.
 * - Keys that open something move focus into it, so the next keys act there.
 */
import type { ToastFn } from "../ds/index.ts";
import {
  LEVELS, MARKET_VIEWS, MARKET_WINDOWS, STRATEGY_VIEWS, openAlerts, setAcked, setHealthFilter, setInstrumentFilter, workspace, setWorkspace, switchInstrumentView, setPref, state, ui,
} from "../lib/store.ts";
import * as f from "../lib/format.ts";
import { STRATEGY_TABS, neighbour } from "../features/strategy/navigation.ts";
import { openSection } from "../features/strategy/openSection.ts";
import { sortedStrategies } from "../features/strategies/model.tsx";
import { PRESET_KEYS, PRESETS } from "../lib/strategyColumns.ts";
import { toggleExpanded } from "../features/books/Ladder.tsx";
import { navigate, type Route } from "./router.ts";
import { openConnectionSettings } from "./connection.ts";
import { goBack, goForward } from "./history.ts";
import { healthUnknown } from "./tabSignal.ts";
import { canPopOut, popOut, popOutMarket } from "./popout.ts";
import { toggleDrawer, toggleWatch } from "../lib/desktop.ts";
import type { Shortcut } from "./keys.ts";

export interface ShortcutDeps {
  route: () => Route;
  toggleMenu: () => void;
  openMenu: () => void;
  toggleSheet: () => void;
  toast: ToastFn;
}

// ---------- Helpers that act on what is on screen ----------

const page = () => document.querySelector<HTMLElement>(".frame__page");

/** Clicks a control on the page, if it is there and usable. */
function press(selector: string): boolean {
  const el = page()?.querySelector<HTMLButtonElement>(selector) ?? document.querySelector<HTMLButtonElement>(selector);
  if (!el || el.disabled) return false;
  el.click();
  return true;
}

function cycle<T>(list: readonly T[], value: T, step: number): T {
  const at = list.indexOf(value);
  return list[((at < 0 ? 0 : at) + step + list.length) % list.length];
}

function visibleSelection() {
  const selected = state.prefs.selected;
  return sortedStrategies(ui.healthFilter, state.prefs.strategyView, ui.instrumentFilter)
    .some(s => s.strategy_id === selected) ? selected : null;
}

export function moveOverviewSelection(step: number) {
  const list = sortedStrategies(ui.healthFilter, state.prefs.strategyView, ui.instrumentFilter);
  if (!list.length) return;
  const index = list.findIndex(s => s.strategy_id === state.prefs.selected);
  const next = list[Math.min(list.length - 1, Math.max(0, index < 0 ? 0 : index + step))];
  setPref("selected", next.strategy_id);
  requestAnimationFrame(() => {
    document.querySelector(`.strategies-table tr[data-key="${CSS.escape(next.strategy_id)}"]`)?.scrollIntoView?.({ block: "nearest" });
  });
}

/** The strategies that need the operator, worst first, each once. */
function needingAttention(): string[] {
  const ids: string[] = [];
  for (const alert of openAlerts()) if (!ids.includes(alert.strategyId)) ids.push(alert.strategyId);
  return ids;
}

function goToAttention(step: number, deps: ShortcutDeps) {
  const ids = needingAttention();
  if (!ids.length) {
    // Frozen data raises no alerts, so an empty list says nothing about the fleet.
    if (healthUnknown()) deps.toast("Data is frozen: attention unknown", "info", 2200);
    else deps.toast("Nothing needs attention", "ok", 1800);
    return;
  }
  const route = deps.route();
  const current = route.page === "strategy" ? route.id : state.prefs.selected;
  const at = current ? ids.indexOf(current) : -1;
  const next = ids[at < 0 ? (step > 0 ? 0 : ids.length - 1) : (at + step + ids.length) % ids.length];
  navigate({ page: "strategy", id: next });
}

/**
 * Acknowledges a strategy's open alerts. A single key leaves critical ones
 * open, so one stray press cannot silence them; `all` (shift+E) takes them too.
 */
function acknowledge(id: string | null, deps: ShortcutDeps, all = false): void | false {
  if (!id) return false;
  const open = (state.alertsByStrategy.get(id) ?? []).filter(alert => !alert.acked);
  if (!open.length) {
    deps.toast(`${f.strategyName(id)} has no open alerts`, "info", 1800);
    return;
  }
  const taken = all ? open : open.filter(alert => alert.severity !== "critical");
  const left = open.length - taken.length;
  const rest = left ? `${left} critical left: shift+E to acknowledge ${left === 1 ? "it" : "them"} too` : "";
  if (!taken.length) {
    deps.toast(`${f.strategyName(id)} has ${rest}`, "info", 3000);
    return;
  }
  for (const alert of taken) setAcked(alert, true);
  const done = `Acknowledged ${taken.length === 1 ? "1 alert" : `${taken.length} alerts`} on ${f.strategyName(id)}`;
  deps.toast(rest ? `${done}. ${rest}` : done, "ok", rest ? 3000 : 2200);
}

function stepLevels(pref: "levels" | "bookLevels", step: number) {
  setPref(pref, Math.min(LEVELS.max, Math.max(LEVELS.min, state.prefs[pref] + step)));
}

/** The landmarks F6 moves between, in reading order. */
const REGIONS = [".sidenav", ".topbar", ".frame__page"];

function cycleRegion(step: number) {
  const regions = REGIONS.map(s => document.querySelector<HTMLElement>(s)).filter((el): el is HTMLElement => el != null && el.offsetParent !== null);
  if (!regions.length) return;
  const at = regions.findIndex(el => el.contains(document.activeElement));
  const next = regions[(at + step + regions.length) % regions.length];
  if (!next.hasAttribute("tabindex")) next.setAttribute("tabindex", "-1");
  next.focus();
}

// ---------- Instrument cards: a grid the arrows move through ----------

const slots = () => [...(page()?.querySelectorAll<HTMLElement>(".markets__slot") ?? [])];
const focusedSlot = () => (document.activeElement as HTMLElement | null)?.closest?.<HTMLElement>(".markets__slot") ?? null;

/** Focuses the nearest card in a direction, by where the cards are drawn. */
function moveCardFocus(key: string): void | false {
  const all = slots();
  if (!all.length) return false;
  const from = focusedSlot();
  if (!from) {
    all[0].focus();
    return;
  }
  const a = from.getBoundingClientRect();
  const ax = a.left + a.width / 2, ay = a.top + a.height / 2;
  let best: HTMLElement | null = null;
  let bestScore = Infinity;
  for (const el of all) {
    if (el === from) continue;
    const b = el.getBoundingClientRect();
    const dx = b.left + b.width / 2 - ax, dy = b.top + b.height / 2 - ay;
    const ahead = key === "ArrowRight" ? dx > 1 : key === "ArrowLeft" ? dx < -1 : key === "ArrowDown" ? dy > 1 : dy < -1;
    if (!ahead) continue;
    // Along the direction counts once, across it counts double: the card in line wins.
    const along = key === "ArrowRight" || key === "ArrowLeft" ? Math.abs(dx) : Math.abs(dy);
    const across = key === "ArrowRight" || key === "ArrowLeft" ? Math.abs(dy) : Math.abs(dx);
    const score = along + across * 2;
    if (score < bestScore) { bestScore = score; best = el; }
  }
  // At an edge, left and right go on to the previous or next card in order.
  if (!best && (key === "ArrowRight" || key === "ArrowLeft")) {
    best = all[all.indexOf(from) + (key === "ArrowRight" ? 1 : -1)] ?? null;
  }
  best?.focus();
}

function moveCard(step: number): void | false {
  const slot = focusedSlot();
  const instrument = slot?.dataset.instrument;
  if (!instrument) return false;
  const list = workspace().slice();
  const at = list.findIndex(p => p.instrument === instrument);
  const to = at + step;
  if (at < 0 || to < 0 || to >= list.length) return;
  const [item] = list.splice(at, 1);
  list.splice(to, 0, item);
  setWorkspace(list);
  requestAnimationFrame(() => page()?.querySelector<HTMLElement>(`.markets__slot[data-instrument="${CSS.escape(instrument)}"]`)?.focus());
}

function removeCard(deps: ShortcutDeps): void | false {
  const slot = focusedSlot();
  const instrument = slot?.dataset.instrument;
  if (!instrument) return false;
  const all = slots();
  const at = all.indexOf(slot!);
  setWorkspace(workspace().filter(p => p.instrument !== instrument));
  deps.toast(`Removed ${instrument}`, "info", 1800);
  requestAnimationFrame(() => {
    const rest = slots();
    (rest[Math.min(at, rest.length - 1)] ?? page()?.querySelector<HTMLElement>("[data-shortcut='add']"))?.focus();
  });
}

// ---------- The table ----------

export function buildShortcuts(deps: ShortcutDeps): Shortcut[] {
  const onStrategy = () => { const r = deps.route(); return r.page === "strategy" ? r.id : null; };
  const list: Shortcut[] = [
    // General
    { id: "menu", keys: "mod+k", label: "Search or run a command", group: "General", scope: "global", inFields: true, run: () => deps.toggleMenu() },
    { id: "menu-slash", keys: "/", label: "Search or run a command", group: "General", scope: "global", hidden: true, run: () => deps.openMenu() },
    { id: "sheet", keys: "?", label: "Keyboard shortcuts", group: "General", scope: "global", run: () => deps.toggleSheet(), command: { icon: "info", label: "Show keyboard shortcuts" } },
    { id: "attention-next", keys: "n", label: "Next strategy needing attention", group: "General", scope: "global", run: () => goToAttention(1, deps), command: { icon: "alert" } },
    { id: "attention-prev", keys: "shift+n", label: "Previous strategy needing attention", group: "General", scope: "global", run: () => goToAttention(-1, deps) },
    { id: "region", keys: "F6", also: ["shift+F6"], label: "Move between navigation, top bar and page", group: "General", scope: "global", run: event => cycleRegion(event.shiftKey ? -1 : 1) },
    ...(canPopOut ? [{
      id: "go-connection", keys: "mod+shift+,", label: "Connection settings", group: "Go to", scope: "global" as const,
      run: openConnectionSettings, inFields: true, command: { icon: "sliders" as const },
    }, {
      id: "window", keys: "mod+n", label: "Open this view in a new window (the focused book, on Instruments)", group: "General", scope: "global" as const,
      run: () => {
        const card = focusedSlot()?.querySelector<HTMLElement>("[data-instrument]");
        if (card?.dataset.instrument) popOutMarket(card.dataset.instrument);
        else popOut();
      },
      command: { icon: "popout" as const, label: "Open in a new window" },
    }, {
      id: "watch", keys: "mod+shift+m", label: "Open or close the watch window, kept above other apps", group: "General", scope: "global" as const,
      run: () => toggleWatch(),
      command: { icon: "pulse" as const, label: "Watch window" },
    }, {
      id: "drawer", keys: "mod+shift+d", label: "Open or close the drawer on the screen edge", group: "General", scope: "global" as const,
      run: () => toggleDrawer(),
      command: { icon: "panelRight" as const, label: "Drawer" },
    }] : []),
    {
      id: "theme", keys: "shift+t", label: "Switch light or dark theme", group: "General", scope: "global",
      run: () => setPref("theme", state.prefs.theme === "dark" ? "light" : "dark"),
    },

    // Go to
    { id: "go-overview", keys: "g o", label: "Overview", group: "Go to", scope: "global", run: () => navigate({ page: "overview" }) },
    { id: "go-instruments", keys: "g i", label: "Instruments", group: "Go to", scope: "global", run: () => navigate({ page: "markets" }) },
    { id: "go-simulations", keys: "g m", label: "Simulations", group: "Go to", scope: "global", run: () => navigate({ page: "simulations" }) },
    // The open strategy's link if there is one, else the first: arrows and Tab go on from there.
    { id: "go-switcher", keys: "g s", label: "Strategy list", group: "Go to", scope: "global", run: () => { document.querySelector<HTMLElement>(".sidenav__strategy[aria-current=page], .sidenav__strategy")?.focus(); } },
    { id: "go-back", keys: "mod+[", label: "Back", group: "Go to", scope: "global", run: () => goBack() },
    { id: "go-forward", keys: "mod+]", label: "Forward", group: "Go to", scope: "global", run: () => goForward() },
    { id: "go-settings", keys: "g ,", label: "Settings", group: "Go to", scope: "global", run: () => navigate({ page: "settings" }) },
    { id: "nav-fold", keys: "mod+b", label: "Fold or unfold the navigation", group: "Go to", scope: "global", run: () => setPref("navCollapsed", !state.prefs.navCollapsed) },
    {
      id: "go-strategy", keys: "g 1", also: ["2", "3", "4", "5", "6", "7", "8", "9"].map(n => `g ${n}`), label: "Strategy 1 to 9, in the list's order", group: "Go to", scope: "global",
      run: event => {
        const strategy = sortedStrategies(null)[Number(event.key) - 1];
        if (!strategy) return false;
        navigate({ page: "strategy", id: strategy.strategy_id });
      },
    },

    // Overview
    { id: "ov-down", keys: "j", also: ["ArrowDown"], label: "Next strategy", group: "Strategies table", scope: "overview", run: () => moveOverviewSelection(1) },
    { id: "ov-up", keys: "k", also: ["ArrowUp"], label: "Previous strategy", group: "Strategies table", scope: "overview", run: () => moveOverviewSelection(-1) },
    {
      id: "ov-open", keys: "Enter", also: ["o"], label: "Open the selected strategy", group: "Strategies table", scope: "overview",
      run: () => { const id = visibleSelection(); if (!id) return false; navigate({ page: "strategy", id }); },
    },
    {
      id: "ov-views", keys: "1", also: ["2", "3", "4"], label: `Columns: ${PRESET_KEYS.map(k => PRESETS[k].label).join(", ")}`, group: "Strategies table", scope: "overview",
      run: event => setPref("tableView", PRESET_KEYS[Number(event.key) - 1]),
    },
    { id: "ov-scope-next", keys: "]", label: "Next list: online, running, all", group: "Strategies table", scope: "overview", run: () => setPref("strategyView", cycle(STRATEGY_VIEWS, state.prefs.strategyView, 1)) },
    { id: "ov-scope-prev", keys: "[", label: "Previous list", group: "Strategies table", scope: "overview", run: () => setPref("strategyView", cycle(STRATEGY_VIEWS, state.prefs.strategyView, -1)) },
    { id: "ov-filter", keys: "f", label: "Filter by health or instrument", group: "Strategies table", scope: "overview", run: () => { if (!press(".strategy-filter__trigger .ds-filter")) return false; }, command: { icon: "sliders" } },
    {
      id: "ov-clear", keys: "Escape", label: "Clear filters", group: "Strategies table", scope: "overview",
      when: () => ui.healthFilter != null || ui.instrumentFilter != null,
      run: () => { setHealthFilter(null); setInstrumentFilter(null); },
    },
    { id: "ov-ack", keys: "e", label: "Acknowledge the selected strategy's non-critical alerts", group: "Strategies table", scope: "overview", run: () => acknowledge(visibleSelection(), deps), command: { icon: "check" } },
    { id: "ov-ack-all", keys: "shift+e", label: "Acknowledge all the selected strategy's alerts, critical too", group: "Strategies table", scope: "overview", run: () => acknowledge(visibleSelection(), deps, true) },

    // Strategy
    {
      id: "st-next", keys: "j", label: "Next strategy", group: "Strategy", scope: "strategy",
      run: () => { const id = onStrategy(); const next = id && neighbour(id, 1); if (next && next !== id) navigate({ page: "strategy", id: next }); },
    },
    {
      id: "st-prev", keys: "k", label: "Previous strategy", group: "Strategy", scope: "strategy",
      run: () => { const id = onStrategy(); const prev = id && neighbour(id, -1); if (prev && prev !== id) navigate({ page: "strategy", id: prev }); },
    },
    {
      id: "st-tabs", keys: "1", also: ["2", "3", "4"], label: `Section: ${STRATEGY_TABS.map(t => t.label).join(", ")}`, group: "Strategy", scope: "strategy",
      run: event => openSection(STRATEGY_TABS[Number(event.key) - 1].value),
    },
    {
      id: "st-tab-next", keys: "]", also: ["["], label: "Next or previous section", group: "Strategy", scope: "strategy",
      run: event => {
        const index = STRATEGY_TABS.findIndex(tab => tab.value === state.prefs.strategyTab);
        openSection(cycle(STRATEGY_TABS, STRATEGY_TABS[index], event.key === "]" ? 1 : -1).value);
      },
    },
    { id: "st-controls", keys: "c", label: "Controls", group: "Strategy", scope: "strategy", run: () => openSection("controls"), command: { icon: "sliders", label: "Open controls" } },
    {
      id: "st-mode", keys: "m", label: "Change mode (asks to confirm)", group: "Strategy", scope: "strategy", command: { icon: "bolt", label: "Change mode…" },
      run: () => {
        openSection("controls", { focusMode: true });
      },
    },
    { id: "st-ack", keys: "e", label: "Acknowledge this strategy's non-critical alerts", group: "Strategy", scope: "strategy", run: () => acknowledge(onStrategy(), deps), command: { icon: "check" } },
    { id: "st-ack-all", keys: "shift+e", label: "Acknowledge all this strategy's alerts, critical too", group: "Strategy", scope: "strategy", run: () => acknowledge(onStrategy(), deps, true) },
    {
      id: "st-window", keys: "w", label: "Next price chart window", group: "Strategy", scope: "strategy",
      run: () => {
        const windows = MARKET_WINDOWS.map(w => w.value);
        setPref("marketWindow", cycle(windows, state.prefs.marketWindow as (typeof windows)[number], 1));
      },
    },
    { id: "st-more", keys: "+", also: ["="], label: "More book levels", group: "Strategy", scope: "strategy", run: () => stepLevels("bookLevels", 1) },
    { id: "st-fewer", keys: "-", label: "Fewer book levels", group: "Strategy", scope: "strategy", run: () => stepLevels("bookLevels", -1) },
    {
      id: "st-back", keys: "Escape", label: "Back to Overview", group: "Strategy", scope: "strategy",
      run: () => {
        // Only when nothing has focus: Esc on a control or menu is for that.
        if (document.querySelector('[data-phase="holding"]')) return false;
        const active = document.activeElement;
        if (active && active !== document.body && !active.matches(".frame__page, .topbar, #strategy-section")) {
          (active as HTMLElement).blur();
          return;
        }
        navigate({ page: "overview" });
      },
    },

    // Instruments
    { id: "mk-move", keys: "ArrowRight", also: ["ArrowLeft", "ArrowUp", "ArrowDown"], label: "Move between cards", group: "Instruments", scope: "markets", run: event => moveCardFocus(event.key) },
    { id: "mk-reorder", keys: "alt+ArrowRight", also: ["alt+ArrowLeft", "alt+ArrowDown", "alt+ArrowUp"], label: "Move the focused card", group: "Instruments", scope: "markets", run: event => moveCard(event.key === "ArrowRight" || event.key === "ArrowDown" ? 1 : -1) },
    { id: "mk-remove", keys: "x", also: ["Backspace", "Delete"], label: "Remove the focused card", group: "Instruments", scope: "markets", run: () => removeCard(deps) },
    {
      id: "mk-chart", keys: "Enter", label: "Show or hide the focused card's chart", group: "Instruments", scope: "markets",
      when: () => state.prefs.marketView === "ladders",
      run: () => { const instrument = focusedSlot()?.dataset.instrument; if (!instrument) return false; toggleExpanded(instrument); },
    },
    { id: "mk-add", keys: "a", label: "Add an instrument", group: "Instruments", scope: "markets", run: () => { if (!press("[data-shortcut='add']")) return false; }, command: { icon: "plus" } },
    ...([-1, 1] as const).map(step => ({
      id: step === 1 ? "mk-next" : "mk-prev", keys: step === 1 ? "]" : "[",
      label: step === 1 ? "Next instrument view" : "Previous instrument view", group: "Instruments", scope: "markets" as const,
      when: () => state.prefs.instrumentViews.items.length > 1,
      run: () => {
        if (document.documentElement.dataset.reordering || document.querySelector('[data-reorder-grip][aria-pressed="true"]')) return false;
        const { active, items } = state.prefs.instrumentViews;
        switchInstrumentView(cycle(items.map(item => item.name), active, step));
      },
    })),
    { id: "mk-view", keys: "v", label: "Next display mode: ladders, price, both", group: "Instruments", scope: "markets", run: () => setPref("marketView", cycle(MARKET_VIEWS, state.prefs.marketView, 1)) },
    {
      id: "mk-window", keys: "w", label: "Next chart window", group: "Instruments", scope: "markets",
      run: () => {
        const windows = MARKET_WINDOWS.map(w => w.value);
        setPref("marketWindow", cycle(windows, state.prefs.marketWindow as (typeof windows)[number], 1));
      },
    },
    { id: "mk-orders", keys: "o", label: "Show or hide our orders on the charts", group: "Instruments", scope: "markets", run: () => setPref("marketOrders", !state.prefs.marketOrders) },
    { id: "mk-more", keys: "+", also: ["="], label: "More levels", group: "Instruments", scope: "markets", run: () => stepLevels("levels", 1) },
    { id: "mk-fewer", keys: "-", label: "Fewer levels", group: "Instruments", scope: "markets", run: () => stepLevels("levels", -1) },
  ];
  return list;
}
