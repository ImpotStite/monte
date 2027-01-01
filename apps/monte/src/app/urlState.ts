// Keeps the view choices of the page on screen in its URL, both ways: a
// link with parameters opens that view, and a choice made on the page is
// written back, so the address bar can always be shared as it is.

import { useEffect, useRef } from "react";
import {
  LEVELS, LOG_FILTERS, MARKET_VIEWS, MARKET_WINDOWS, STRATEGY_TABS, TABLE_VIEWS, setHealthFilter, setInstrumentFilter, setLogFilter, workspace, setPref, state, ui, useTopics, STRATEGY_VIEWS,
  type StrategyView,
} from "../lib/store.ts";
import { openLinkedView } from "../lib/instrumentViews.ts";
import { DEFAULT_PREFS } from "../lib/prefs.ts";
import { COMPARE_VIEWS, SIM_TABS, isImported, setBaseline, setCompare, setCompareView, setSimTab, simView, useSimView } from "../lib/simulations.ts";
import type { Severity } from "../lib/types.ts";
import { hashParams, parseRoute, provideParams, replaceParams, routeHref, useHash, type Route } from "./router.ts";

const SEVERITIES: Severity[] = ["critical", "warning", "ok"];

const pick = <T extends string>(value: string | null, allowed: readonly T[]): T | null =>
  value != null && (allowed as readonly string[]).includes(value) ? (value as T) : null;

/** Takes the view choices a URL names; leaves the rest as they are. */
function applyFromUrl(hash: string) {
  const route = parseRoute(hash);
  const params = hashParams(hash);
  if (route.page === "overview") {
    const columns = pick(params.get("columns"), TABLE_VIEWS);
    if (columns && columns !== state.prefs.tableView) setPref("tableView", columns);
    const show = pick<StrategyView>(params.get("show"), STRATEGY_VIEWS);
    if (show && show !== state.prefs.strategyView) setPref("strategyView", show);
    // Filters are part of the address: links carry them (provideParams), so
    // one missing means none, and Back returns to the unfiltered table.
    const health = pick(params.get("health"), SEVERITIES);
    if (health !== ui.healthFilter) setHealthFilter(health);
    if (params.has("market")) {
      // An empty value is an empty choice (nothing shown), not every market.
      const markets = new Set((params.get("market") ?? "").split(",").map(item => item.trim()).filter(Boolean));
      const current = ui.instrumentFilter;
      if (!current || current.size !== markets.size || [...markets].some(m => !current.has(m))) setInstrumentFilter(markets);
    } else if (ui.instrumentFilter) setInstrumentFilter(null);
  } else if (route.page === "strategy") {
    const tab = pick(params.get("tab"), STRATEGY_TABS);
    if (tab && tab !== state.prefs.strategyTab) setPref("strategyTab", tab);
    const log = pick(params.get("log"), LOG_FILTERS) ?? "all";
    if (tab === "log" && log !== ui.logFilter) setLogFilter(log);
  } else if (route.page === "simulations") {
    if (route.id) {
      const tab = pick(params.get("tab"), SIM_TABS);
      if (tab && !isImported(route.id)) setSimTab(tab);
    } else {
      // The cases to compare are part of the address, as the overview's filters are.
      setCompare((params.get("compare") ?? "").split(",").map(item => item.trim()).filter(Boolean));
      setBaseline(params.get("baseline") ?? undefined);
      setCompareView(pick(params.get("figures"), COMPARE_VIEWS) ?? "table");
    }
  } else if (route.page === "markets") {
    const list = (name: string) => (params.get(name) ?? "").split(",").map(item => item.trim()).filter(Boolean);
    if (params.has("markets")) {
      const markets = Array.from(new Set(list("markets")));
      const next = openLinkedView(state.prefs.instrumentViews, markets);
      if (next !== state.prefs.instrumentViews) setPref("instrumentViews", next);
    }
    const view = pick(params.get("view"), MARKET_VIEWS);
    if (view && view !== state.prefs.marketView) setPref("marketView", view);
    const chartWindow = MARKET_WINDOWS.find(w => w.label === params.get("window"));
    if (chartWindow && chartWindow.value !== state.prefs.marketWindow) setPref("marketWindow", chartWindow.value);
    if (params.has("orders")) {
      const orders = params.get("orders") !== "0";
      if (orders !== state.prefs.marketOrders) setPref("marketOrders", orders);
    }
    const levels = Math.round(Number(params.get("levels")));
    if (params.has("levels") && levels >= LEVELS.min && levels <= LEVELS.max && levels !== state.prefs.levels) setPref("levels", levels);
    if (params.has("expanded")) {
      const expanded = list("expanded");
      if (expanded.join(",") !== state.prefs.expanded.join(",")) setPref("expanded", expanded);
    }
  }
}

/** The parameters that describe the page as it is shown now. */
function currentParams(hash: string): URLSearchParams {
  const route = parseRoute(hash);
  const params = new URLSearchParams();
  if (route.page === "overview") {
    if (state.prefs.tableView !== DEFAULT_PREFS.tableView) params.set("columns", state.prefs.tableView);
    if (state.prefs.strategyView !== DEFAULT_PREFS.strategyView) params.set("show", state.prefs.strategyView);
    if (ui.healthFilter) params.set("health", ui.healthFilter);
    if (ui.instrumentFilter) params.set("market", [...ui.instrumentFilter].sort().join(","));
  } else if (route.page === "strategy") {
    params.set("tab", state.prefs.strategyTab);
    if (state.prefs.strategyTab === "log" && ui.logFilter !== "all") params.set("log", ui.logFilter);
  } else if (route.page === "simulations") {
    if (route.id) {
      if (!isImported(route.id)) params.set("tab", simView().tab);
    } else if (simView().compare.length) {
      params.set("compare", simView().compare.join(","));
      const baseline = simView().baseline;
      if (baseline) params.set("baseline", baseline);
      if (simView().compareView !== "table") params.set("figures", simView().compareView);
    }
  } else if (route.page === "markets") {
    const instruments = workspace().map(panel => panel.instrument);
    if (instruments.length) params.set("markets", instruments.join(","));
    if (state.prefs.marketView !== DEFAULT_PREFS.marketView) params.set("view", state.prefs.marketView);
    const chartWindow = MARKET_WINDOWS.find(w => w.value === state.prefs.marketWindow);
    if (chartWindow && chartWindow.value !== DEFAULT_PREFS.marketWindow) params.set("window", chartWindow.label);
    if (!state.prefs.marketOrders) params.set("orders", "0");
    params.set("levels", String(state.prefs.levels));
    const open = state.prefs.expanded.filter(i => instruments.includes(i));
    if (open.length && state.prefs.marketView === "ladders") params.set("expanded", open.join(","));
  }
  return params;
}

provideParams((route: Route) => currentParams(routeHref(route, new URLSearchParams())));

export function useUrlState() {
  const hash = useHash();
  useTopics("prefs");
  useSimView();
  const seen = useRef<string | null>(null);
  useEffect(() => {
    if (hash !== seen.current) applyFromUrl(hash);
    replaceParams(currentParams(hash));
    seen.current = window.location.hash;
  });
}
