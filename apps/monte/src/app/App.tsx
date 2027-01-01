import { Suspense, lazy, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { CommandMenu, ConfirmProvider, ToastProvider, TooltipLayer, animateCards, animateLayout, cx, useToast, type Command, type ToastFn } from "../ds/index.ts";
import { invalidateLogReads, loadLog } from "../lib/log.ts";
import * as api from "../lib/api.ts";
import { applyAppearance, resolveMode } from "../lib/appearance.ts";
import { isDesktop, isSecondaryWindow } from "../lib/desktop.ts";
import * as f from "../lib/format.ts";
import * as store from "../lib/store.ts";
import { dataFrozen, dataLive, onAlerts, onLayoutChange, setPref, state, strategyInstruments, useStore, useTopics } from "../lib/store.ts";
import { OverviewPage } from "../features/overview/OverviewPage.tsx";
import { STRATEGY_TABS } from "../features/strategy/navigation.ts";
import { addPanels } from "../features/markets/panels.ts";
import { simulationPageName } from "../lib/simulations.ts";
import { sortedStrategies, strategiesIn } from "../features/strategies/model.tsx";
import { PRESETS, PRESET_KEYS, visibleColumns } from "../lib/strategyColumns.ts";
import { ConnectionBanner, SideNav, TopBar } from "./Shell.tsx";
import { toggleNotifications } from "./notifications.ts";
import { navigate, useRoute, type Route } from "./router.ts";
import { PendingWatcher, recheckControls } from "./controls.tsx";
import { connectionActions, openConnectionSettings } from "./connection.ts";
import { setPageName, updateTabSignal } from "./tabSignal.ts";
import { useUrlState } from "./urlState.ts";
import { buildShortcuts } from "./shortcuts.ts";
import { openSection } from "../features/strategy/openSection.ts";
import { available, cancelPending, dispatch, type Scope, type Shortcut } from "./keys.ts";
import { SequenceHint, ShortcutSheet } from "./ShortcutSheet.tsx";
import { initSounds } from "../lib/sounds.ts";
import { desktopIntro, initialIntro, listenForSetup, rememberIntro, type IntroKey } from "../features/onboarding/intro.ts";
import { IntroCover } from "../features/onboarding/IntroCover.tsx";
import { watchConnection } from "../features/connection/desktop.ts";
import { deferred } from "./deferred.tsx";
import { PageSkeleton } from "./PageSkeleton.tsx";

const StrategyPage = deferred(() => import("../features/strategy/StrategyPage.tsx").then(m => m.StrategyPage));
const MarketsPage = deferred(() => import("../features/markets/MarketsPage.tsx").then(m => m.MarketsPage));
const ShellGlow = lazy(() => import("./ShellGlow.tsx"));
const Onboarding = lazy(() => import("../features/onboarding/Onboarding.tsx").then(m => ({ default: m.Onboarding })));

// Pages that are not on screen when the console opens load when first shown:
// the drawer and the watch window are windows of their own, Settings is rare.
const DrawerPage = lazy(() => import("../features/drawer/DrawerPage.tsx").then(m => ({ default: m.DrawerPage })));
const WatchPage = lazy(() => import("../features/watch/WatchPage.tsx").then(m => ({ default: m.WatchPage })));
// Simulations are read now and then, away from the live pages.
const SimulationsPage = deferred(() => import("../features/simulations/SimulationsPage.tsx").then(m => m.SimulationsPage));
const SimulationPage = deferred(() => import("../features/simulations/SimulationPage.tsx").then(m => m.SimulationPage));
const SettingsPage = deferred(() => import("../features/settings/SettingsPage.tsx").then(m => m.SettingsPage));

// Every page is fetched shortly after the first one is up, the live ones
// first, so going to one does not wait. The skeletons are for whoever is
// faster than that, and for slow lines.
if (typeof window !== "undefined" && !/^#\/?(drawer|watch)\b/.test(window.location.hash)) {
  setTimeout(() => { StrategyPage.preload(); MarketsPage.preload(); }, 1000);
  setTimeout(() => { SimulationsPage.preload(); SimulationPage.preload(); SettingsPage.preload(); }, 3000);
}

// Cards travel to their new places when a preference rearranges them, and
// the open alerts close up over one that was acknowledged.
onLayoutChange(change => {
  if (change.kind === "cards") animateCards({ exits: change.exits });
  else animateLayout(document.querySelectorAll(".alert-list"), { exits: true });
});

/** Keeps the event stream, history and log in step with what is on screen. */
function useBackend(route: Route) {
  const focused = route.page === "strategy" ? route.id : route.page === "drawer" || route.page === "watch" ? null : state.prefs.selected;
  const focusedRef = useRef(focused);
  focusedRef.current = focused;
  // The overview charts every strategy, so it needs every history.
  const fleetRef = useRef(false);
  fleetRef.current = route.page === "overview";
  // Only the books this page shows. The drawer and the watch window show none.
  const needs: store.BookNeeds = route.page === "strategy" ? { strategy: route.id }
    : route.page === "overview" ? { strategy: null, everyTraded: visibleColumns(state.prefs).includes("midOffset") }
      : route.page === "markets" ? { strategy: null, workspace: true }
        : { strategy: null };
  const needsRef = useRef(needs);
  needsRef.current = needs;

  const stream = useMemo(() => {
    const sync = () => stream.open(store.wantedInstruments(needsRef.current));
    const stream = Object.assign(
      api.createStream({
        snapshot: data => {
          if (store.applySnapshot(data)) {
            explainModes();
            sync();
          }
        },
        log: store.applyLog,
        instruments: store.applyInstruments,
        open: ({ resumed }) => {
          // Log lines broadcast while the stream was down were missed: read the logs again.
          if (resumed) {
            invalidateLogReads();
            // The histories have a gap too; the focused one is read just below.
            for (const id of state.history.keys()) staleHistory.add(id);
          }
          // Also what failed before the backend could be reached; what was read is not read twice.
          if (focusedRef.current) load(focusedRef.current);
        },
        alive: store.backendAlive,
        error: ({ retryAt, silent }) => store.setDisconnected(
          retryAt == null ? "Lost the event stream; reconnecting…" : silent ? "No updates from the backend" : "Cannot reach the backend",
          retryAt,
        ),
      }),
      { sync },
    );
    return stream;
  }, []);

  useEffect(() => initSounds(), []);

  // Probe again after every recovery, including first startup without a tunnel.
  const live = useStore(() => store.dataLive() ? state.connectionEpoch + 1 : 0);
  useEffect(() => {
    if (!live) return;
    void recheckControls();
    const timer = window.setInterval(() => { if (state.access !== "available") void recheckControls(); }, 15_000);
    return () => window.clearInterval(timer);
  }, [live]);

  // As soon as there is something to chart, not at the next tick.
  useEffect(() => { if (live) loadFleetHistory(() => fleetRef.current); }, [live, route.page]);

  useEffect(() => {
    stream.sync();
    connectionActions.retryNow = stream.retryNow;
    return () => stream.close();
  }, [stream]);

  // The tab title and notifications follow every recount, even in the background.
  useEffect(() => onAlerts(updateTabSignal), []);
  // The tab's title names the page: history, the tab list and screen readers say where this is.
  useEffect(() => {
    setPageName(route.page === "strategy" ? f.strategyName(route.id)
      : route.page === "overview" ? "Overview" : route.page === "markets" ? "Instruments" : route.page === "settings" ? "Settings"
      : route.page === "simulations" ? simulationPageName(route.id) : null);
  }, [route]);

  // A new page or focus changes which books the stream must
  // carry; the stream compares and reopens only when they differ.
  useTopics("prefs");
  useEffect(() => {
    stream.sync();
  });
  useEffect(() => {
    if (focused) load(focused);
  }, [focused]);

  useEffect(() => {
    const timer = setInterval(() => {
      store.sample();
      // History is fetched once per strategy and run, then kept current from the stream.
      const id = focusedRef.current;
      if (id && !state.logStatus.has(id)) void loadLog(id);
      if (id && (!state.history.has(id) || state.historyErrors.has(id))) void loadHistory(id);
      loadFleetHistory(() => fleetRef.current);
    }, 1000);
    return () => clearInterval(timer);
  }, []);
}

const historyLoading = new Set<string>();
/** Histories read before the stream dropped: kept on screen until read again. */
const staleHistory = new Set<string>();
/** A long run's history is close to a megabyte: a few at a time, so live updates keep their turn. */
const FLEET_LOADS = 3;

/**
 * Reads the history of the strategies reporting now, once each; the stream
 * keeps them current. Each one read makes room for the next, for as long as
 * the page that shows them all is `open`.
 */
function loadFleetHistory(open: () => boolean) {
  if (!open() || !dataLive()) return;
  for (const strategy of strategiesIn("online")) {
    if (historyLoading.size >= FLEET_LOADS) return;
    const id = strategy.strategy_id;
    if (!state.history.has(id) || staleHistory.has(id)) void loadHistory(id).then(read => { if (read) loadFleetHistory(open); });
  }
}

/** True once the history is in; false when it was not read, for the next tick to try again. */
async function loadHistory(id: string): Promise<boolean> {
  if (historyLoading.has(id)) return false;
  historyLoading.add(id);
  staleHistory.delete(id);
  const session = state.sessions.get(id);
  let failed = false;
  try {
    const history = await api.fetchHistory(id);
    if (session !== state.sessions.get(id)) return false;
    if (history.session_id && session && history.session_id !== session) throw new Error("History belongs to another run");
    store.setHistory(id, history);
    return true;
  } catch {
    if (session !== state.sessions.get(id)) return false;
    failed = true;
    state.historyErrors.add(id);
    store.invalidate("history");
    return false;
  } finally {
    if (failed) window.setTimeout(() => historyLoading.delete(id), 10_000);
    else historyLoading.delete(id);
  }
}

function load(id: string) {
  void loadHistory(id);
  void loadLog(id);
}

/**
 * Why a strategy is stopped or reducing is only in its log. Live changes
 * arrive on the stream; for one that was already out of Normal when the
 * console opened, its stored log is read once, so "stopped by itself" is
 * not reported as a plain stop after a reload.
 */
function explainModes() {
  for (const strategy of store.state.strategies.values()) {
    const id = strategy.strategy_id;
    if (strategy.mode === "Normal" || state.logStatus.has(id) || store.state.modeChanges.has(id)) continue;
    void loadLog(id);
  }
}


function commands(toast: ToastFn, shortcuts: Shortcut[], scope: Scope): Command[] {
  // What can be done here first, each with its key, so the menu teaches them.
  const actions: Command[] = available(shortcuts, scope)
    .filter(shortcut => shortcut.command && shortcut.id !== "menu")
    .map(shortcut => ({
      id: `k-${shortcut.id}`,
      group: "Actions",
      label: shortcut.command!.label ?? shortcut.label,
      icon: shortcut.command!.icon,
      shortcut: shortcut.keys,
      run: () => { shortcut.run(new KeyboardEvent("keydown")); },
    }));
  const list: Command[] = [
    ...actions,
    { id: "go-overview", group: "Go to", label: "Overview", icon: "overview", shortcut: "g o", run: () => navigate({ page: "overview" }) },
    { id: "go-markets", group: "Go to", label: "Instruments", icon: "markets", shortcut: "g i", run: () => navigate({ page: "markets" }) },
    { id: "go-simulations", group: "Go to", label: "Simulations", icon: "flask", shortcut: "g m", run: () => navigate({ page: "simulations" }) },
  ];
  for (const [index, s] of sortedStrategies(null).entries()) {
    list.push({
      id: `s-${s.strategy_id}`,
      group: "Strategies",
      label: f.strategyName(s.strategy_id),
      hint: f.modeLabel(s.mode),
      icon: "strategy",
      keywords: strategyInstruments(s).join(" "),
      shortcut: index < 9 ? `g ${index + 1}` : undefined,
      run: () => navigate({ page: "strategy", id: s.strategy_id }),
    });
  }
  const current = state.prefs.selected;
  if (current) {
    for (const [index, tab] of STRATEGY_TABS.entries()) {
      list.push({
        id: `t-${tab.value}`,
        group: `${f.strategyName(current)}`,
        label: tab.label,
        icon: tab.value === "log" ? "log" : tab.value === "controls" ? "sliders" : tab.value === "orders" ? "orders" : "chart",
        shortcut: scope === "strategy" ? String(index + 1) : undefined,
        run: () => {
          if (scope === "strategy") return openSection(tab.value);
          setPref("strategyTab", tab.value);
          navigate({ page: "strategy", id: current });
        },
      });
    }
  }
  PRESET_KEYS.forEach((key, index) => list.push({
    id: `v-${key}`,
    group: "Table columns",
    label: `${PRESETS[key].label} columns`,
    hint: PRESETS[key].hint,
    icon: "layers",
    shortcut: scope === "overview" ? String(index + 1) : undefined,
    run: () => {
      setPref("tableView", key);
      navigate({ page: "overview" });
    },
  }));
  for (const instrument of Array.from(state.instruments).sort()) {
    list.push({
      id: `m-${instrument}`,
      group: "Add to instruments",
      label: instrument,
      icon: "book",
      run: () => {
        addPanels([instrument]);
        navigate({ page: "markets" });
      },
    });
  }
  list.push({
    id: "keys",
    group: "Preferences",
    label: state.prefs.characterKeys ? "Turn off single-key shortcuts" : "Turn on single-key shortcuts",
    hint: "For voice input",
    icon: "sliders",
    run: () => setPref("characterKeys", !state.prefs.characterKeys),
  });
  list.push({
    id: "notify",
    group: "Preferences",
    label: state.prefs.notify ? "Turn off desktop notifications" : "Turn on desktop notifications",
    hint: "Critical alerts while in the background",
    icon: "bell",
    run: () => void toggleNotifications(toast),
  });
  list.push({
    id: "theme",
    group: "Preferences",
    label: state.prefs.theme === "dark" ? "Switch to light theme" : "Switch to dark theme",
    icon: state.prefs.theme === "dark" ? "sun" : "moon",
    shortcut: "shift+t",
    run: () => setPref("theme", state.prefs.theme === "dark" ? "light" : "dark"),
  });
  return list;
}

function Console() {
  const route = useRoute();
  const [intro, setIntro] = useState(() => initialIntro(route, isDesktop, isSecondaryWindow));
  const [introKey, setIntroKey] = useState<IntroKey | null>(isDesktop ? null : "introDone");
  // Cold starts need no console until the exit animation measures its wordmark.
  // Replaying from Settings keeps the existing page and focus target mounted.
  const [keepShell, setKeepShell] = useState(false);
  const [menuOpen, setMenuOpen] = useState(false);
  const [sheetOpen, setSheetOpen] = useState(false);
  const toast = useToast();
  useBackend(route);
  useUrlState();
  useTopics("prefs");

  const { theme, themeMode, palette, customAccent, customChrome, marketColors, pnlColors, density } = state.prefs;
  useEffect(() => {
    applyAppearance({ mode: theme, palette, custom: { accent: customAccent, chrome: customChrome }, market: marketColors, pnl: pnlColors, density });
  }, [theme, palette, customAccent, customChrome, marketColors, pnlColors, density]);
  // Following the system: light or dark as macOS changes.
  useEffect(() => {
    if (themeMode !== "system") return;
    const query = window.matchMedia?.("(prefers-color-scheme: light)");
    const follow = () => { const mode = resolveMode("system"); if (mode !== state.prefs.theme) setPref("themeMode", "system"); };
    follow();
    query?.addEventListener?.("change", follow);
    return () => query?.removeEventListener?.("change", follow);
  }, [themeMode]);

  // The strategy on screen is the one other views follow.
  const routeId = route.page === "strategy" ? route.id : null;
  useEffect(() => {
    if (routeId && state.prefs.selected !== routeId) setPref("selected", routeId);
  }, [routeId]);

  const openMenu = useCallback(() => setMenuOpen(true), []);

  // One table of shortcuts feeds the key handler, the sheet, the menu and the hints.
  const routeRef = useRef(route);
  routeRef.current = route;
  const shortcuts = useMemo(() => buildShortcuts({
    route: () => routeRef.current,
    toggleMenu: () => { setSheetOpen(false); setMenuOpen(open => !open); },
    openMenu: () => setMenuOpen(true),
    toggleSheet: () => { setMenuOpen(false); setSheetOpen(open => !open); },
    toast,
  }), [toast]);
  const scope: Scope = route.page;
  useEffect(() => {
    if (intro !== null) {
      cancelPending();
      return;
    }
    const onKey = (event: KeyboardEvent) => {
      if (document.querySelector(".intro-surface")) return;
      const overlay = menuOpen || sheetOpen || document.querySelector(".ds-scrim, .ds-popover") != null;
      if (dispatch(event, shortcuts, { scope: routeRef.current.page, characterKeys: state.prefs.characterKeys, overlay })) return;
      // Esc in a field leaves the field, so the page's keys work again.
      if (event.key === "Escape" && event.target instanceof HTMLElement && event.target.matches("input, textarea, select")) event.target.blur();
    };
    const onBlur = () => cancelPending();
    document.addEventListener("keydown", onKey);
    window.addEventListener("blur", onBlur);
    return () => {
      document.removeEventListener("keydown", onKey);
      window.removeEventListener("blur", onBlur);
    };
  }, [intro, menuOpen, sheetOpen, shortcuts]);

  const closeIntro = useCallback(() => {
    rememberIntro(null);
    setIntro(null);
  }, []);
  const goToConnection = useCallback(() => {
    setMenuOpen(false);
    setSheetOpen(false);
    closeIntro();
    openConnectionSettings();
  }, [closeIntro]);
  useEffect(() => {
    // Secondary windows follow connection changes without opening the introduction.
    if (route.page === "drawer" || route.page === "watch" || isSecondaryWindow) return watchConnection();
    const stop = watchConnection(desktop => {
      const { key, step } = desktopIntro(desktop, state.prefs);
      setIntroKey(key);
      // A late poll must not replace a resumed step or an explicit menu choice.
      setIntro(current => current === "checking" ? step : current);
    });
    const unsubscribe = listenForSetup(target => {
      if (target === "connection") goToConnection();
      else {
        rememberIntro(0);
        setKeepShell(true);
        setIntro(0);
      }
    });
    return () => { stop?.(); unsubscribe(); };
  }, [goToConnection]);

  // Only what the frame itself shows: each page follows its own data.
  const frozen = useStore(dataFrozen);
  // A page that took the place of a skeleton had no entrance; the next one has its own.
  const page = useRef<HTMLElement>(null);
  const address = "id" in route ? `${route.page}/${route.id ?? ""}` : route.page;
  useLayoutEffect(() => { delete page.current?.dataset.skeleton; }, [address]);
  if (intro === "checking") return <IntroCover onSettings={goToConnection} />;
  if (route.page === "drawer") {
    return (
      <>
        <Suspense fallback={null}><DrawerPage /></Suspense>
        <TooltipLayer />
      </>
    );
  }
  if (route.page === "watch") {
    return (
      <div className={cx("watch-shell", frozen && "shell--frozen")}>
        <Suspense fallback={null}><WatchPage /></Suspense>
        <TooltipLayer />
      </div>
    );
  }
  const shell = (
    <div
      className={cx(
        "shell",
        "shell--top",
        frozen && "shell--frozen",
        state.prefs.navCollapsed && "shell--nav-folded",
        isDesktop && "shell--titlebar",
      )}
    >
      {intro == null ? <Suspense fallback={null}><ShellGlow light={state.prefs.theme === "light"} /></Suspense> : null}
      <SideNav route={route} />
      <div className="main">
        <TopBar onSearch={openMenu} />
        <div className="frame">
          <main ref={page} className="frame__page">
            <Suspense fallback={<PageSkeleton route={route} />}>
              {route.page === "overview" ? <OverviewPage /> : null}
              {route.page === "strategy" ? <StrategyPage key={route.id} id={route.id} /> : null}
              {route.page === "markets" ? <MarketsPage /> : null}
              {route.page === "simulations" ? (route.id ? <SimulationPage key={route.id} id={route.id} /> : <SimulationsPage />) : null}
              {route.page === "settings" ? <SettingsPage tab={route.tab} onShortcuts={() => setSheetOpen(true)} /> : null}
            </Suspense>
          </main>
        </div>
      </div>
      <ConnectionBanner />
      <PendingWatcher />
      <TooltipLayer />
      {menuOpen ? <CommandMenu commands={commands(toast, shortcuts, scope)} onClose={() => setMenuOpen(false)} /> : null}
      {sheetOpen ? <ShortcutSheet shortcuts={shortcuts} scope={scope} onClose={() => setSheetOpen(false)} /> : null}
      <SequenceHint shortcuts={shortcuts} scope={scope} />
    </div>
  );
  return (
    <>
      {intro === null || keepShell ? shell : null}
      {intro !== null ? (
        <Suspense fallback={<IntroCover />}>
          <Onboarding startAt={intro} doneKey={introKey} onReveal={() => setKeepShell(true)} onDone={closeIntro} />
        </Suspense>
      ) : null}
    </>
  );
}

export function App() {
  return (
    <ToastProvider>
      <ConfirmProvider>
        <Console />
      </ConfirmProvider>
    </ToastProvider>
  );
}
