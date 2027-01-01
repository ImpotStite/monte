// Links written for the LiveViewer's own page (and its `--default-query`)
// carry their view in the query string: `?strats=all&instrument=…`,
// `?markets=…&view=grid`, `?chart=<strategy>`. The console keeps its view in
// the hash instead, so such a link is translated once, on arrival, into the
// console's address for the same view.

const VIEWS: Record<string, string> = { grid: "price", both: "both" };
const WINDOWS = new Set(["1m", "5m", "15m", "30m"]);
const SHOWS = new Set(["all", "online", "running"]);

const list = (params: URLSearchParams, ...names: string[]) =>
  Array.from(new Set(names.flatMap(name => params.getAll(name)).flatMap(value => value.split(",")).map(item => item.trim()).filter(Boolean)));

/** The console hash for a LiveViewer query string, or null when it names nothing the console knows. */
export function legacyHash(search: string): string | null {
  const params = new URLSearchParams(search);
  // One strategy's chart or log: its page, on that tab.
  const strategy = params.get("chart") || params.get("log");
  if (strategy) {
    const id = `Strategy:${strategy.replace(/^Strategy:/, "")}`;
    return `#/strategy/${encodeURIComponent(id)}?tab=${params.get("chart") ? "performance" : "log"}`;
  }
  // Open ladders: the instruments page with the same books and view.
  const markets = list(params, "markets", "market");
  if (markets.length) {
    const out = new URLSearchParams({ markets: markets.join(",") });
    const view = VIEWS[params.get("view") ?? ""];
    if (view) out.set("view", view);
    const window = params.get("window");
    if (window && WINDOWS.has(window)) out.set("window", window);
    if (params.get("orders") === "0") out.set("orders", "0");
    const levels = params.get("levels");
    if (levels && /^\d+$/.test(levels)) out.set("levels", levels);
    const expanded = list(params, "expanded");
    if (expanded.length) out.set("expanded", expanded.join(","));
    return `#/markets?${decodeURIComponent(out.toString())}`;
  }
  // The strategy table: which strategies, and the instrument filter.
  const show = params.get("strats");
  const instruments = list(params, "instrument");
  if ((show && SHOWS.has(show)) || params.has("instrument")) {
    const out = new URLSearchParams();
    if (show && SHOWS.has(show)) out.set("show", show);
    if (params.has("instrument")) out.set("market", instruments.join(","));
    return `#/overview?${decodeURIComponent(out.toString())}`;
  }
  return null;
}

/** Rewrites the address in place when it arrived as a LiveViewer link. Run before the app reads the hash. */
export function adoptLegacyUrl() {
  if (!window.location.search || (window.location.hash && window.location.hash !== "#")) return;
  const hash = legacyHash(window.location.search);
  if (hash) window.history.replaceState(null, "", `${window.location.pathname}${hash}`);
}
