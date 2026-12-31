const URL_PARAM_LEVELS = "levels";
// The server shows this tag only when --read-only / LIVE_VIEWER_READ_ONLY is active.
const viewerReadOnly = document.querySelector(".read-only-tag")?.hidden === false;
// Present only on loopback launches with an auto-generated per-launch token.
const viewerControlToken = document.querySelector('meta[name="live-viewer-control-token"]')?.content || "";
const URL_PARAM_MARKETS = "markets";
const URL_PARAM_STRATEGIES = "strategies";
const URL_PARAM_LOG = "log";
const URL_PARAM_CHART = "chart";
const URL_PARAM_SORT = "sort";
const URL_PARAM_VIEW = "view";
const URL_PARAM_WINDOW = "window";
const URL_PARAM_EXPANDED = "expanded";
const URL_PARAM_ORDERS = "orders";
const MARKET_WINDOWS = { "1m": 60000, "5m": 300000, "15m": 900000, "30m": 1800000 };
const marketChartHistory = new window.MarketChartHistory();
const expandedLadders = new Set(initialListParam(URL_PARAM_EXPANDED));
const selectedMarketStrategy = new Map();
const marketChartHover = new Map();
// Density steps for expanded contiguous-tick ladders (index 0 = normal, higher = denser/more ticks).
const LADDER_DENSITIES = [
  { rowPx: 24, fontPx: 12 },
  { rowPx: 18, fontPx: 11 },
  { rowPx: 14, fontPx: 10 },
  { rowPx: 11, fontPx: 9 },
  { rowPx: 9, fontPx: 8 },
];
const manualLadderDensity = new Map(); // canonicalInstrument -> index in LADDER_DENSITIES
const initialViewParam = new URLSearchParams(window.location.search).get(URL_PARAM_VIEW);
let marketView = (initialViewParam === "grid" || initialViewParam === "both") ? initialViewParam : "ladders";
let marketWindowMs = MARKET_WINDOWS[new URLSearchParams(window.location.search).get(URL_PARAM_WINDOW)] || 300000;
let marketShowOrders = new URLSearchParams(window.location.search).get(URL_PARAM_ORDERS) !== "0";
function initialListParam(name) {
  const raw = new URLSearchParams(window.location.search).get(name) || "";
  return raw.split(",").map(v => String(v || "").trim().toUpperCase()).filter(Boolean);
}
const LOG_LINE_LIMIT = 2000;
// Gas token and explorers by EVM chain ID.
const CHAINS = {
  1: { gas: "ETH", address: "https://etherscan.io/address/", tx: "https://etherscan.io/tx/" },
  137: { gas: "POL", address: "https://polygonscan.com/address/", tx: "https://polygonscan.com/tx/" },
  143: { gas: "MON", address: "https://monadscan.com/address/", tx: "https://monadvision.com/tx/" },
  999: { gas: "HYPE", address: "https://hyperevmscan.io/address/", tx: "https://hyperevmscan.io/tx/" },
  8453: { gas: "ETH", address: "https://basescan.org/address/", tx: "https://basescan.org/tx/" },
  42161: { gas: "ETH", address: "https://arbiscan.io/address/", tx: "https://arbiscan.io/tx/" },
  99901: { gas: "HYPE" },
};
// Venues whose instrument IDs carry no chain ID.
const VENUE_CHAINS = { KURU2: 143, CRYSTAL: 143, HELLOTRADE: 143, TRAVIX: 143, POLYMARKET: 137 };

/// The chain an instrument such as UNIV3.8453.ETHUSDC_500 trades on.
function instrumentChain(instrument) {
  const [venue, chainId] = String(instrument ?? "").split(".");
  return CHAINS[VENUE_CHAINS[venue] ?? chainId] ?? { gas: "Native" };
}
const books = new Map();
const fairValueMidpointEmas = new Map();
const FAIR_VALUE_MIDPOINT_HALF_LIFE_MS = 10000;
const feeds = new Map();
const strategies = new Map();
// Unread errors received by this page; opening a log acknowledges them.
const strategyErrorCounts = new Map();
// A cancel or modify refused because the order had already filled is logged
// as an error but not counted: a quoting strategy races its own fills all the
// time. The bot names the reason (`RejectReason::code`); a replace whose
// parent had already left the book is one where the fill won.
const FILL_RACE_KINDS = new Set(["cancel_reject", "modify_reject"]);
const FILL_RACE_REASONS = new Set(["order_already_filled", "replaced_order_gone"]);
// Nor is a post-only submit or modify refused because the market moved to its
// price first: the venue did what post-only asks.
const POST_ONLY_KINDS = new Set(["reject", "modify_reject"]);

function isExpectedReject(line) {
  return (FILL_RACE_KINDS.has(line.kind) && FILL_RACE_REASONS.has(line.reject_reason))
    || (POST_ONLY_KINDS.has(line.kind) && line.reject_reason === "post_only_would_cross");
}

// A refused modify can leave the parent resting. Its rolled-back cancel and
// the modify reject share an event time but can arrive in separate updates.
// Count a rollback immediately, then undo it once both halves are known.
const pendingRejects = new Map();

function errorCountDelta(strategyId, lines) {
  let delta = 0;
  let pending = pendingRejects.get(strategyId);
  for (const line of lines) {
    if (line.kind === "new_session") pending?.clear();
    if (line.level !== "error") continue;
    const expected = isExpectedReject(line);
    if (!expected) delta++;

    const rollback = line.kind === "cancel_reject" && line.reject_reason === "batch_rolled_back";
    const benignModify = line.kind === "modify_reject" && expected;
    if (!rollback && !benignModify) continue;
    const parent = rollback ? line.internal_order_id : line.replaces_order_id;
    if (!parent) continue;

    if (!pending) {
      pending = new Map();
      pendingRejects.set(strategyId, pending);
    }
    const key = JSON.stringify([parent, line.timestamp_ns]);
    const previous = pending.get(key);
    if (previous && previous !== line.kind) {
      pending.delete(key);
      delta--;
    } else {
      pending.set(key, line.kind);
      // Some rejects have no counterpart. Bound their history like the log.
      if (pending.size > LOG_LINE_LIMIT) pending.delete(pending.keys().next().value);
    }
  }
  return delta;
}
const strategyControlDrafts = new Map();
const strategyControlBusy = new Set();
const strategyDetailsOpen = new Map();
const ladders = new Set(initialMarkets());
let ladderDrag = null;
let laddersPointerDown = false;
const MIN_LEVELS = 1;
const MAX_LEVELS = 200;
const DEFAULT_LEVELS = 8;
const STRATEGY_STALE_MS = 3000;
const STRATEGY_OFFLINE_MS = 10000;
let latestStatus = { connection: "starting", message: "starting" };
let serverBookDepth = 50;
let maxLevels = initialMaxLevels();
let maxLevelsIsUserSet = urlHasParam(URL_PARAM_LEVELS);
let viewerClockOffsetMs = 0;
let renderedInstrumentKey = "";
let emptyLaddersRendered = false;
let strategyPanelRenderDeferred = false;
let strategyPanelInteractionUntil = 0;
let logStrategyId = initialStrategyId(URL_PARAM_LOG);
let logLines = [];
let logRequestToken = 0;
let chartStrategyId = initialStrategyId(URL_PARAM_CHART);
/// The open chart's run: the server's sampled history, then statuses
/// sampled here at the same interval. `null` while it loads.
let chartHistory = null;
/// The newest status since the last sampled point, so the lines reach "now".
let chartLatest = null;
let chartRequestToken = 0;
let chartRenderTimer = null;
let chartHover = null;
let strategySort = initialStrategySort();
// Actor tables open and close with their Risk rows, so their order is not kept
// in the URL.
let actorSort = { key: "", descending: false };

const els = {
  instrumentPicker: document.getElementById("instrument-picker"),
  instrumentMenu: document.getElementById("instrument-menu"),
  instrumentShortcut: document.getElementById("instrument-shortcut"),
  input: document.getElementById("instrument-input"),
  options: document.getElementById("instrument-options"),
  levelsInput: document.getElementById("levels-input"),
  strategyPanel: document.getElementById("strategy-panel"),
  strategyGridHead: document.getElementById("strategy-grid-head"),
  strategyCount: document.getElementById("strategy-count"),
  strategiesPanel: document.getElementById("strategies-panel"),
  logViewer: document.getElementById("log-viewer"),
  logTitle: document.getElementById("log-title"),
  logBody: document.getElementById("log-body"),
  logErrorsOnly: document.getElementById("log-errors-only"),
  logFollow: document.getElementById("log-follow"),
  chartViewer: document.getElementById("chart-viewer"),
  chartTitle: document.getElementById("chart-title"),
  chartBody: document.getElementById("chart-body"),
  chartClose: document.getElementById("chart-close"),
  ladders: document.getElementById("ladders"),
  statusText: document.getElementById("status-text"),
  statusDot: document.getElementById("status-dot"),
  themeToggle: document.getElementById("theme-toggle"),
};

const strategyFilters = new window.StrategyFilters(document.getElementById("strategy-filters"),
  () => renderStrategyPanel({ force: true }));

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  const label = `Switch to ${theme === "dark" ? "light" : "dark"} mode`;
  els.themeToggle.setAttribute("aria-label", label);
  els.themeToggle.title = label;
  try { localStorage.setItem("live-viewer-theme", theme); } catch (_) {}
}

els.themeToggle.addEventListener("click", () => {
  const current = document.documentElement.dataset.theme === "dark" ? "dark" : "light";
  applyTheme(current === "dark" ? "light" : "dark");
});
applyTheme(document.documentElement.dataset.theme === "light" ? "light" : "dark");

window.setInterval(() => {
  if (strategies.size > 0 && els.strategiesPanel.open) {
    renderStrategyPanel();
  }
  if ([...strategies.values()].some(strategy => strategy.recently_filled_orders?.length) || hasFadingTrades()) renderLadders();
}, 1000);

els.strategiesPanel.open = new URLSearchParams(window.location.search).get(URL_PARAM_STRATEGIES) !== "collapsed";
function updateStrategiesTooltip() {
  els.strategiesPanel.querySelector("summary").title = els.strategiesPanel.open
    ? "Collapse strategies" : "Expand strategies";
}
updateStrategiesTooltip();
const marketsPanel = document.getElementById("markets-panel");
for (const panel of [els.strategiesPanel, marketsPanel]) {
  panel.querySelector("summary").addEventListener("mousedown", event => {
    // Repeated toggles should not select words or paragraphs; dragging still can.
    if (event.button === 0 && event.detail > 1) event.preventDefault();
  });
}
marketsPanel.addEventListener("toggle", () => {
  marketsPanel.querySelector("summary").title = marketsPanel.open
    ? "Collapse ladders" : "Expand ladders";
});
els.strategiesPanel.addEventListener("toggle", () => {
  updateStrategiesTooltip();
  syncUrlParams();
  if (els.strategiesPanel.open) renderStrategyPanel();
});

const strategyDivider = document.getElementById("strategy-divider");
const strategyGridScroll = document.getElementById("strategy-grid-scroll");
let strategyResize = null;

function strategyHeightLimit() {
  return Math.max(80, window.innerHeight - 180);
}

function setStrategyHeight(height) {
  const bounded = Math.round(Math.max(80, Math.min(strategyHeightLimit(), height)));
  els.strategiesPanel.style.setProperty("--strategy-table-height", `${bounded}px`);
  updateStrategyDivider();
}

function updateStrategyDivider() {
  strategyDivider.setAttribute("aria-valuemin", "80");
  strategyDivider.setAttribute("aria-valuemax", String(strategyHeightLimit()));
  strategyDivider.setAttribute("aria-valuenow", String(Math.round(strategyGridScroll.getBoundingClientRect().height)));
}

strategyDivider.addEventListener("pointerdown", event => {
  if (event.button !== 0) return;
  event.preventDefault();
  strategyDivider.focus();
  strategyResize = { pointerId: event.pointerId, y: event.clientY, height: strategyGridScroll.getBoundingClientRect().height };
  strategyDivider.setPointerCapture(event.pointerId);
  document.body.classList.add("resizing-strategies");
});
strategyDivider.addEventListener("pointermove", event => {
  if (strategyResize?.pointerId !== event.pointerId) return;
  setStrategyHeight(strategyResize.height + event.clientY - strategyResize.y);
});
function finishStrategyResize(event) {
  if (strategyResize?.pointerId !== event.pointerId) return;
  strategyResize = null;
  document.body.classList.remove("resizing-strategies");
  if (strategyDivider.hasPointerCapture(event.pointerId)) strategyDivider.releasePointerCapture(event.pointerId);
}
strategyDivider.addEventListener("pointerup", finishStrategyResize);
strategyDivider.addEventListener("pointercancel", finishStrategyResize);
strategyDivider.addEventListener("lostpointercapture", finishStrategyResize);
strategyDivider.addEventListener("dblclick", () => {
  els.strategiesPanel.style.removeProperty("--strategy-table-height");
  updateStrategyDivider();
});
strategyDivider.addEventListener("keydown", event => {
  if (!["ArrowUp", "ArrowDown", "Home", "End"].includes(event.key)) return;
  event.preventDefault();
  const height = strategyGridScroll.getBoundingClientRect().height;
  setStrategyHeight(event.key === "Home" ? 80 : event.key === "End" ? strategyHeightLimit()
    : height + (event.key === "ArrowDown" ? 20 : -20));
});
new ResizeObserver(updateStrategyDivider).observe(strategyGridScroll);
window.addEventListener("resize", () => {
  if (els.strategiesPanel.style.getPropertyValue("--strategy-table-height")) {
    setStrategyHeight(parseFloat(els.strategiesPanel.style.getPropertyValue("--strategy-table-height")));
  } else updateStrategyDivider();
});

els.logErrorsOnly.addEventListener("change", () => renderLog());
els.logFollow.addEventListener("change", () => {
  if (els.logFollow.checked) scrollLogToEnd();
});

function updatePanelVisibility() {
  document.getElementById("strategy-panels").hidden = !logStrategyId && !chartStrategyId;
  els.logViewer.hidden = !logStrategyId;
  els.chartViewer.hidden = !chartStrategyId;
}

els.levelsInput.value = String(maxLevels);

els.levelsInput.addEventListener("input", () => {
  maxLevels = parseMaxLevels(els.levelsInput.value) || MIN_LEVELS;
  maxLevelsIsUserSet = true;
  els.levelsInput.value = String(maxLevels);
  syncUrlParams();
  renderLadders();
});

for (const [id, change] of [["levels-decrease", -1], ["levels-increase", 1]]) {
  document.getElementById(id).addEventListener("click", () => {
    els.levelsInput.value = String(Math.min(MAX_LEVELS, Math.max(MIN_LEVELS, maxLevels + change)));
    els.levelsInput.dispatchEvent(new Event("input"));
  });
}

const isMacPlatform = /Mac|iPhone|iPad|iPod/i.test(navigator.platform || navigator.userAgent || "");
if (els.instrumentShortcut) {
  els.instrumentShortcut.textContent = isMacPlatform ? "⌘K" : "Ctrl K";
}

function updateInstrumentShortcutVisibility() {
  if (els.instrumentShortcut) {
    els.instrumentShortcut.hidden = els.input.value.length > 0;
  }
}

function openInstrumentMenu() {
  if (marketChartHover.size > 0) {
    marketChartHover.clear();
    drawVisibleMarketCharts();
  }
  renderInstrumentOptions();
  els.instrumentMenu.hidden = false;
  els.input.setAttribute("aria-expanded", "true");
  positionInstrumentMenu();
}

function closeInstrumentMenu({ blur = false } = {}) {
  els.instrumentMenu.hidden = true;
  els.input.setAttribute("aria-expanded", "false");
  if (blur) els.input.blur();
}

function renderInstrumentOptions() {
  const query = els.input.value.trim().toUpperCase();
  const instruments = Array.from(feeds.keys()).sort().filter(instrument => instrument.includes(query));
  const selected = Array.from(ladders);
  const selectable = instruments.filter(instrument => !ladders.has(instrument));
  const onlyMatch = selectable.length === 1 ? selectable[0] : null;
  const key = JSON.stringify([query, instruments, selected]);
  if (key === renderedInstrumentKey) return;
  renderedInstrumentKey = key;
  els.options.innerHTML = instruments.map(instrument => {
    const isSelected = ladders.has(instrument);
    const isHighlighted = !isSelected && instrument === onlyMatch;
    return `<button type="button" class="instrument-option${isSelected ? " is-selected" : ""}${isHighlighted ? " is-highlighted" : ""}" data-instrument="${escapeHtml(instrument)}"${isSelected ? ' title="Already open"' : ""}><span>${escapeHtml(instrument)}</span>${isSelected ? '<span class="instrument-option-check" aria-hidden="true">✓</span>' : ""}</button>`;
  }).join("") || '<div class="filter-no-matches">No matching instruments</div>';
}

function positionInstrumentMenu() {
  if (els.instrumentMenu.hidden) return;
  els.instrumentMenu.style.left = "0px";
  const rect = els.instrumentMenu.getBoundingClientRect();
  els.instrumentMenu.style.left = `${Math.min(0, window.innerWidth - rect.right - 12)}px`;
  els.instrumentMenu.style.maxHeight = `${Math.max(120, window.innerHeight - rect.top - 12)}px`;
}

els.input.addEventListener("focus", openInstrumentMenu);
els.input.addEventListener("click", openInstrumentMenu);
els.input.addEventListener("input", () => {
  updateInstrumentShortcutVisibility();
  openInstrumentMenu();
});
els.options.addEventListener("click", event => {
  const button = event.target.closest("button[data-instrument]");
  if (!button) return;
  ladders.add(button.dataset.instrument);
  syncUrlParams();
  renderLadders();
  els.input.value = "";
  updateInstrumentShortcutVisibility();
  closeInstrumentMenu({ blur: true });
});
els.instrumentPicker.addEventListener("keydown", event => {
  if (event.key === "Escape") {
    event.preventDefault();
    els.input.value = "";
    updateInstrumentShortcutVisibility();
    closeInstrumentMenu({ blur: true });
  } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
    if (els.instrumentMenu.hidden) openInstrumentMenu();
    const options = [...els.options.querySelectorAll("button:not(.is-selected)")];
    const index = options.indexOf(document.activeElement);
    const next = event.key === "ArrowDown" ? index + 1 : index < 0 ? options.length - 1 : index - 1;
    event.preventDefault();
    (options[next] || els.input).focus();
  } else if (event.key === "Enter" && event.target === els.input) {
    event.preventDefault();
    els.options.querySelector("button:not(.is-selected)")?.click();
  }
});
document.addEventListener("keydown", event => {
  const mod = isMacPlatform ? event.metaKey && !event.ctrlKey : event.ctrlKey && !event.metaKey;
  if (mod && !event.altKey && event.key.toLowerCase() === "k") {
    event.preventDefault();
    if (!marketsPanel.open) marketsPanel.open = true;
    els.input.focus();
    els.input.select();
    openInstrumentMenu();
  }
});
document.addEventListener("click", event => {
  if (!els.instrumentPicker.contains(event.target)) closeInstrumentMenu();
});
els.instrumentPicker.addEventListener("focusout", event => {
  if (!els.instrumentPicker.contains(event.relatedTarget)) closeInstrumentMenu();
});
window.addEventListener("resize", positionInstrumentMenu);

els.strategyPanel.addEventListener("input", event => {
  const control = event.target.closest("[data-strategy-control]");
  if (!control) return;
  updateStrategyDraftField(control.dataset.strategyId, control.dataset.strategyControl, event.target.value);
});

els.strategyPanel.addEventListener("change", event => {
  const control = event.target.closest("[data-strategy-control]");
  if (!control) return;
  const strategyId = control.dataset.strategyId;
  const field = control.dataset.strategyControl;
  updateStrategyDraftField(strategyId, field, event.target.value);
  if (field === "mode") {
    markStrategyPanelInteraction();
    sendStrategyControl(strategyId, { command: "set_mode", mode: event.target.value });
  }
});

els.strategyPanel.addEventListener("pointerdown", event => {
  if (event.target.closest("[data-strategy-control], button, a[href]")) {
    markStrategyPanelInteraction();
  }
});

els.strategyGridHead.addEventListener("click", event => {
  const button = event.target.closest("button[data-strategy-sort]");
  if (!button) return;
  strategySort = nextSort(strategySort, button.dataset.strategySort);
  syncUrlParams();
  renderStrategyPanel({ force: true });
});

els.strategyPanel.addEventListener("click", event => {
  const sortButton = event.target.closest("button[data-actor-sort]");
  if (sortButton) {
    actorSort = nextSort(actorSort, sortButton.dataset.actorSort);
    renderStrategyPanel({ force: true });
    return;
  }
  const button = event.target.closest("button[data-strategy-action]");
  if (!button) return;
  const strategyId = button.dataset.strategyId;
  const action = button.dataset.strategyAction;
  if (action === "log") {
    selectLogStrategy(strategyId);
    return;
  }
  if (action === "ladder") {
    toggleStrategyLadders(strategyId);
    return;
  }
  if (action === "chart") {
    selectChartStrategy(strategyId);
    return;
  }
  if (action === "details") {
    strategyDetailsOpen.set(strategyId, !strategyDetailsOpen.get(strategyId));
    renderStrategyPanel({ force: true });
    return;
  }
  markStrategyPanelInteraction();
  const draft = draftForStrategy(strategyId);
  if (action === "set-drawdown") {
    const params = drawdownParamsFromDraft(draft);
    if (!params) {
      window.alert("Enter a number in both drawdown fields; 0 turns a limit off.");
      return;
    }
    sendStrategyControl(strategyId, { command: "set_drawdown_params", ...params });
  } else if (action === "reset-hwm") {
    sendStrategyControl(strategyId, { command: "reset_high_water_mark" });
  }
});

els.strategyPanel.addEventListener("focusout", () => {
  window.setTimeout(() => {
    if (strategyPanelRenderDeferred && !strategyPanelHasActiveControl()) {
      renderStrategyPanel();
    }
  }, 0);
});

els.ladders.addEventListener("pointerdown", event => {
  if (event.button !== 0 || ladderDrag) return;
  laddersPointerDown = true;
  if (event.target.closest("button, select, input")) {
    removeLadderFromEvent(event);
    return;
  }
  const handle = event.target.closest(".ladder-drag-handle");
  if (handle) {
    event.preventDefault();
    ladderDrag = {
      pointerId: event.pointerId,
      x: event.clientX,
      y: event.clientY,
      element: handle.closest(".ladder, .grid-tile"),
      moved: false,
    };
    els.ladders.setPointerCapture(event.pointerId);
    return;
  }
  removeLadderFromEvent(event);
});

els.ladders.addEventListener("pointermove", event => {
  if (ladderDrag?.pointerId !== event.pointerId) return;
  if (!ladderDrag.moved && Math.hypot(event.clientX - ladderDrag.x, event.clientY - ladderDrag.y) < 5) return;
  ladderDrag.moved = true;
  ladderDrag.element.classList.add("ladder-dragging");
  const target = document.elementFromPoint(event.clientX, event.clientY)?.closest(".ladder, .grid-tile");
  if (!target || target === ladderDrag.element || target.parentElement !== els.ladders) return;
  const children = Array.from(els.ladders.children);
  const after = children.indexOf(ladderDrag.element) < children.indexOf(target);
  els.ladders.insertBefore(ladderDrag.element, after ? target.nextSibling : target);
});

function finishLadderDrag(event) {
  if (ladderDrag?.pointerId !== event.pointerId) return;
  const { pointerId, moved } = ladderDrag;
  ladderDrag = null;
  laddersPointerDown = false;
  if (moved && event.type === "pointerup") {
    const ordered = Array.from(els.ladders.children, element => element.dataset.instrument);
    // Preserve any ladders added while live rendering was paused.
    const added = Array.from(ladders).filter(instrument => !ordered.includes(instrument));
    const remaining = ordered.filter(instrument => ladders.has(instrument));
    ladders.clear();
    [...remaining, ...added].forEach(instrument => ladders.add(instrument));
    syncUrlParams();
  }
  if (els.ladders.hasPointerCapture(pointerId)) els.ladders.releasePointerCapture(pointerId);
  renderLadders();
}

els.ladders.addEventListener("pointerup", finishLadderDrag);
els.ladders.addEventListener("pointercancel", finishLadderDrag);
els.ladders.addEventListener("lostpointercapture", finishLadderDrag);

window.addEventListener("pointerup", () => {
  if (!laddersPointerDown) return;
  laddersPointerDown = false;
});
window.addEventListener("pointercancel", () => {
  laddersPointerDown = false;
});

els.ladders.addEventListener("click", event => {
  const zoomBtn = event.target.closest("button[data-ladder-zoom]");
  if (zoomBtn) {
    event.preventDefault();
    event.stopPropagation();
    laddersPointerDown = false;
    const inst = canonicalInstrument(zoomBtn.dataset.instrument);
    const delta = Number(zoomBtn.dataset.ladderZoom);
    const cur = ladderDensityIndex(inst, books.get(inst));
    const next = Math.max(0, Math.min(LADDER_DENSITIES.length - 1, cur + delta));
    manualLadderDensity.set(inst, next);
    renderLadders();
    return;
  }
  const expandBtn = event.target.closest("button[data-expand-ladder]");
  if (expandBtn) {
    event.preventDefault();
    event.stopPropagation();
    laddersPointerDown = false;
    const inst = canonicalInstrument(expandBtn.dataset.expandLadder);
    if (marketView === "both") {
      // Switching off one chart from "Both" drops into "Ladders" with all other ladders kept expanded.
      for (const other of ladders) expandedLadders.add(canonicalInstrument(other));
      expandedLadders.delete(inst);
      marketView = "ladders";
    } else if (expandedLadders.has(inst)) {
      expandedLadders.delete(inst);
    } else {
      expandedLadders.add(inst);
    }
    syncMarketToolbarState();
    syncUrlParams();
    renderLadders();
    return;
  }
  laddersPointerDown = false;
  removeLadderFromEvent(event);
});

els.ladders.addEventListener("change", event => {
  const sel = event.target.closest("select.market-strat-select");
  if (!sel) return;
  selectedMarketStrategy.set(sel.dataset.instrument, sel.value);
  sel.blur();
  renderLadders();
});

els.ladders.addEventListener("pointermove", event => {
  const wrap = event.target.closest(".ladder-chart-wrap[data-chart-instrument]");
  if (!wrap) {
    if (marketChartHover.size > 0) {
      marketChartHover.clear();
      drawVisibleMarketCharts();
    }
    return;
  }
  const inst = wrap.dataset.chartInstrument;
  const rect = wrap.getBoundingClientRect();
  const isAligned = wrap.dataset.aligned === "1";
  const leftPad = isAligned ? 6 : 8;
  const rightPad = isAligned ? 0 : 66;
  const xFrac = Math.min(1, Math.max(0, (event.clientX - rect.left - leftPad) / Math.max(1, rect.width - leftPad - rightPad)));
  marketChartHover.clear();
  marketChartHover.set(inst, { xFrac });
  drawVisibleMarketCharts();
});

els.ladders.addEventListener("pointerleave", () => {
  if (marketChartHover.size === 0) return;
  marketChartHover.clear();
  drawVisibleMarketCharts();
});

document.addEventListener("click", event => {
  const viewBtn = event.target.closest("[data-market-view]");
  if (viewBtn) {
    const v = viewBtn.dataset.marketView;
    marketView = (v === "grid" || v === "both") ? v : "ladders";
    syncMarketToolbarState();
    syncUrlParams();
    renderLadders();
    return;
  }
  const winBtn = event.target.closest("[data-market-window]");
  if (winBtn) {
    const ms = Number(winBtn.dataset.marketWindow);
    if (Number.isFinite(ms) && ms > 0) {
      marketWindowMs = ms;
      syncMarketToolbarState();
      syncUrlParams();
      drawVisibleMarketCharts();
    }
    return;
  }
  const ordersBtn = event.target.closest("[data-market-orders-toggle]");
  if (ordersBtn) {
    marketShowOrders = !marketShowOrders;
    syncMarketToolbarState();
    syncUrlParams();
    drawVisibleMarketCharts();
    return;
  }
  const sortBtn = event.target.closest("[data-market-sort-alpha]");
  if (sortBtn) {
    const sorted = Array.from(ladders).sort((a, b) => a.localeCompare(b));
    ladders.clear();
    sorted.forEach(inst => ladders.add(inst));
    syncUrlParams();
    renderLadders();
    return;
  }
  const sortLiveBtn = event.target.closest("[data-market-sort-live]");
  if (sortLiveBtn) {
    const hasLiveStrategy = inst =>
      strategiesForInstrument(inst).some(s => String(s.mode || "").toLowerCase() !== "stopped");
    const live = [];
    const rest = [];
    for (const inst of ladders) {
      if (hasLiveStrategy(inst)) live.push(inst);
      else rest.push(inst);
    }
    ladders.clear();
    [...live, ...rest].forEach(inst => ladders.add(inst));
    syncUrlParams();
    renderLadders();
  }
});

function syncMarketToolbarState() {
  document.querySelectorAll("[data-market-view]").forEach(btn => {
    const active = btn.dataset.marketView === marketView;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-pressed", String(active));
  });
  document.querySelectorAll("[data-market-window]").forEach(btn => {
    const active = Number(btn.dataset.marketWindow) === marketWindowMs;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-pressed", String(active));
  });
  document.querySelectorAll("[data-market-orders-toggle]").forEach(btn => {
    btn.classList.toggle("active", marketShowOrders);
    btn.setAttribute("aria-pressed", String(marketShowOrders));
  });
}

function canonicalInstrument(value) {
  return String(value || "").trim().toUpperCase();
}

function applySnapshot(snapshot) {
  if (snapshot.now_unix_ms != null && Number.isFinite(Number(snapshot.now_unix_ms))) {
    viewerClockOffsetMs = Date.now() - Number(snapshot.now_unix_ms);
  }
  serverBookDepth = parseMaxLevels(snapshot.book_depth) || serverBookDepth;
  if (!maxLevelsIsUserSet) {
    maxLevels = Math.min(DEFAULT_LEVELS, serverBookDepth);
    els.levelsInput.value = String(maxLevels);
    if (ladders.size > 0 && !urlHasParam(URL_PARAM_LEVELS)) {
      syncUrlParams();
    }
  }
  latestStatus = snapshot.status || latestStatus;
  addAvailableInstruments(snapshot.available_instruments);
  books.clear();
  for (const feed of snapshot.feeds || []) {
    feeds.set(feed.instrument, feed);
  }
  for (const book of snapshot.books || []) {
    books.set(book.instrument, book);
    if (!feeds.has(book.instrument)) {
      feeds.set(book.instrument, { instrument: book.instrument, feed_id: book.instrument, channel: "default" });
    }
  }
  for (const strategy of snapshot.strategies || []) {
    if (shouldApplyStrategyStatus(strategies.get(strategy.strategy_id), strategy)) {
      strategies.set(strategy.strategy_id, strategy);
      if (strategy.strategy_id === chartStrategyId) appendChartStatus(strategy);
      for (const instrument of strategyInstruments(strategy)) {
        if (!feeds.has(instrument)) feeds.set(instrument, { instrument, feed_id: instrument });
      }
      syncStrategyDraft(strategy);
    }
  }
  updateFairValueMidpointEmas(performance.now());
  marketChartHistory.recordSnapshot(currentViewerUnixMs(), books, strategies, {
    canonicalInstrument,
    strategyTelemetryStatus,
    finiteOrNull,
  });
  render();
}

// Instruments seen live; the server lists them in its first snapshot and
// sends an `instruments` event when the list changes.
function addAvailableInstruments(instruments) {
  for (const instrument of instruments || []) {
    if (!feeds.has(instrument)) feeds.set(instrument, { instrument, feed_id: instrument, channel: "default" });
  }
}

function fairValueMidpointKey(strategy, actor) {
  return JSON.stringify([strategy.strategy_id, strategy.session_id, actor.actor_id,
    canonicalInstrument(actor.instrument), actor.valuation]);
}

function updateFairValueMidpointEmas(nowMs) {
  const active = new Set();
  for (const strategy of strategies.values()) {
    if (strategyTelemetryStatus(strategy).label !== "Online") continue;
    for (const actor of strategy.actors || []) {
      const book = books.get(canonicalInstrument(actor.instrument));
      const mid = finiteOrNull(book?.mid);
      const value = finiteOrNull(actor.fair_value_number);
      if (!actor.fair_value_is_valid || value === null || mid === null || mid <= 0
          || book.valid === false) continue;
      const sample = (value - mid) / mid * 10000;
      if (!Number.isFinite(sample)) continue;
      const key = fairValueMidpointKey(strategy, actor);
      active.add(key);
      const previous = fairValueMidpointEmas.get(key);
      const elapsed = previous ? Math.max(0, nowMs - previous.time) : 0;
      const weight = -Math.expm1(-Math.LN2 * elapsed / FAIR_VALUE_MIDPOINT_HALF_LIFE_MS);
      fairValueMidpointEmas.set(key, {
        value: previous ? previous.value + weight * (sample - previous.value) : sample,
        time: nowMs,
      });
    }
  }
  for (const key of fairValueMidpointEmas.keys()) {
    if (!active.has(key)) fairValueMidpointEmas.delete(key);
  }
}

function renderFairValueMidpointEma(strategy) {
  const labels = new Map();
  for (const actor of strategy.actors || []) {
    const instrument = canonicalInstrument(actor.instrument);
    const ema = fairValueMidpointEmas.get(fairValueMidpointKey(strategy, actor));
    const rounded = ema && strategyTelemetryStatus(strategy).label === "Online"
      ? Number(ema.value.toFixed(2)) : null;
    const label = rounded === null ? "—" : `${rounded > 0 ? "+" : ""}${rounded.toFixed(2)}`;
    const key = JSON.stringify([instrument, label]);
    const group = labels.get(key) || { instrument, label, actors: [] };
    group.actors.push(actor.actor_id);
    labels.set(key, group);
  }
  return Array.from(labels.values(), group =>
    `<div title="${escapeHtml(`${group.instrument}: ${group.actors.join(", ")}`)}">${escapeHtml(group.label)}</div>`
  ).join("") || "—";
}

function shouldApplyStrategyStatus(existing, incoming) {
  if (!existing) return true;
  if (existing.session_id !== incoming.session_id) return true;
  return Number(incoming.sequence ?? 0) >= Number(existing.sequence ?? 0);
}

function render() {
  renderStatus();
  els.strategyCount.textContent = strategies.size > 0 ? String(strategies.size) : "";
  if (els.strategiesPanel.open) {
    renderStrategyPanel();
  }
  renderInstrumentOptions();
  renderLadders();
}

function renderStrategyPanel({ force = false } = {}) {
  const filterItems = Array.from(strategies.values(), strategy => ({
    strategy,
    telemetry: [strategyTelemetryStatus(strategy).label],
    state: [strategy.mode === "ReducePosition" ? "Reduce" : strategy.mode || "Unknown"],
    instrument: strategyInstruments(strategy),
  }));
  strategyFilters.update(filterItems.map(({ strategy, ...item }) => item));
  if (!force && strategyPanelHasActiveControl()) {
    strategyPanelRenderDeferred = true;
    return;
  }
  strategyPanelRenderDeferred = false;
  const items = sortRows(
    filterItems.filter(item => strategyFilters.matches(item)).map(item => item.strategy)
      .sort((a, b) => a.strategy_id.localeCompare(b.strategy_id)),
    STRATEGY_SORT_VALUES,
    strategySort,
  );
  renderStrategySortHeaders();
  els.strategyPanel.innerHTML = items.length > 0
    ? items.map(renderStrategyRow).join("")
    : `<tr class="empty-row"><td colspan="${STRATEGY_GRID_COLUMNS}">${strategies.size ? "No strategies match these filters" : "No strategy has published status yet"}</td></tr>`;
}

function strategyPanelHasActiveControl() {
  const active = document.activeElement;
  // Keep links in the DOM through pointer clicks and keyboard activation.
  return Boolean(active && els.strategyPanel.contains(active) && active.closest("[data-strategy-control], a[href]"))
    || Date.now() < strategyPanelInteractionUntil;
}

function markStrategyPanelInteraction() {
  strategyPanelInteractionUntil = Date.now() + 1000;
}

const MARKOUT_HORIZONS_SECONDS = [0, 1, 2, 4, 8, 16, 32, 64, 128, 256];

const STRATEGY_GRID_COLUMNS = 18 + MARKOUT_HORIZONS_SECONDS.length;

const TELEMETRY_SORT_ORDER = { Online: 0, Stale: 1, Offline: 2, Unknown: 3 };

// What each sortable column orders by. A value of null (an invalid mark, no
// PnL yet) sorts last in either direction.
const STRATEGY_SORT_VALUES = {
  strategy: strategy => strategy.strategy_id,
  state: strategy => strategy.mode,
  instruments: strategy => strategyInstruments(strategy).join(","),
  telemetry: strategy => TELEMETRY_SORT_ORDER[strategyTelemetryStatus(strategy).label],
  pnl: strategy => finiteOrNull(strategy.pnl),
  // Positions are in different units, so they compare instrument by
  // instrument in the order the column lists them, never summed.
  positions: strategy => {
    const positions = new Map((strategy.positions || [])
      .map(position => [canonicalInstrument(position.instrument), position.position]));
    return strategyInstruments(strategy).map(instrument => finiteOrNull(positions.get(instrument) ?? 0));
  },
  fair_value: strategy => strategy.pnl_mark_valid ? finiteOrNull(strategy.fair_value) : null,
  open_orders: strategy => (strategy.active_orders || []).length,
  submits: strategy => finiteOrNull(strategy.submit_actions_sent ?? 0),
  cancels: strategy => finiteOrNull(strategy.cancel_actions_sent ?? 0),
  fills: strategy => finiteOrNull(strategy.fills ?? 0),
  rejects: strategy => finiteOrNull(strategy.rejects),
  cancel_rejects: strategy => finiteOrNull(strategy.cancel_rejects),
  volume: strategy => finiteOrNull(strategy.fill_volume_quote ?? 0),
  gas: strategy => finiteOrNull(strategy.gas_spent_mon),
  ...Object.fromEntries(MARKOUT_HORIZONS_SECONDS
    .map(seconds => [`markout_${seconds}s`, strategy => strategyMarkout(strategy, seconds)])),
  errors: strategy => strategyErrorCounts.get(strategy.strategy_id) || 0,
};

const ACTOR_SORT_VALUES = {
  actor: actor => actor.actor_id,
  instrument: actor => actor.instrument,
  valuation: actor => actor.valuation,
  fair_value: actor => actor.fair_value_is_valid ? finiteOrNull(actor.fair_value_number) : null,
};

function initialStrategySort() {
  const value = new URLSearchParams(window.location.search).get(URL_PARAM_SORT) || "";
  const descending = value.startsWith("-");
  return { key: descending ? value.slice(1) : value, descending };
}

/// A first click sorts a column ascending; clicking it again reverses it.
function nextSort(sort, key) {
  return sort.key === key ? { key, descending: !sort.descending } : { key, descending: false };
}

/// Rows keep their incoming order when the sort is unset, unknown, or tied.
function sortRows(rows, sortValues, sort) {
  if (!Object.hasOwn(sortValues, sort.key)) return rows;
  const value = sortValues[sort.key];
  const keyed = rows.map(row => ({ row, value: value(row) }));
  keyed.sort((a, b) => {
    if (a.value == null || b.value == null) {
      return (a.value == null) - (b.value == null);
    }
    const order = compareSortValues(a.value, b.value);
    return sort.descending ? -order : order;
  });
  return keyed.map(entry => entry.row);
}

function compareSortValues(a, b) {
  if (Array.isArray(a)) {
    for (let index = 0; index < Math.max(a.length, b.length); index += 1) {
      if (a[index] == null || b[index] == null) {
        if (a[index] !== b[index]) return (a[index] == null) - (b[index] == null);
        continue;
      }
      const order = compareSortValues(a[index], b[index]);
      if (order !== 0) return order;
    }
    return 0;
  }
  if (typeof a === "number") return a - b;
  return String(a).localeCompare(String(b), undefined, { numeric: true });
}

function finiteOrNull(value) {
  const number = Number(value);
  return value == null || !Number.isFinite(number) ? null : number;
}

function sortAttributes(sort, key) {
  return sort.key === key ? ` aria-sort="${sort.descending ? "descending" : "ascending"}"` : "";
}

/// The strategy grid's head is static, so its sort marks are set in place.
function renderStrategySortHeaders() {
  for (const button of els.strategyGridHead.querySelectorAll("button[data-strategy-sort]")) {
    const th = button.closest("th");
    if (button.dataset.strategySort === strategySort.key) {
      th.setAttribute("aria-sort", strategySort.descending ? "descending" : "ascending");
    } else {
      th.removeAttribute("aria-sort");
    }
  }
}

function renderStrategyRow(strategy) {
  const id = escapeHtml(strategy.strategy_id);
  const draft = draftForStrategy(strategy.strategy_id);
  const telemetry = strategyTelemetryStatus(strategy);
  const busy = strategyControlBusy.has(strategy.strategy_id) ? " disabled" : "";
  const detailsOpen = Boolean(strategyDetailsOpen.get(strategy.strategy_id));
  const logSelected = strategy.strategy_id === logStrategyId;
  const instruments = strategyInstruments(strategy);
  const laddersVisible = strategyLaddersVisible(instruments);
  const pnl = Number(strategy.pnl);
  const pnlClass = !Number.isFinite(pnl) || pnl === 0 ? "" : pnl > 0 ? " pnl-positive" : " pnl-negative";
  const fairValue = strategy.pnl_mark_valid
    ? escapeHtml(formatMaybePrice(strategy.fair_value))
    : `<span class="muted" title="PnL mark invalid">invalid</span>`;
  // Staleness and gaps always hold the strategy. Only required books
  // can hold it while crossed or unseeded. Older publishers require all books.
  const requiredBooks = (strategy.feeds || []).filter(feed => feed.requires_book !== false);
  const crossedFeeds = requiredBooks.filter(feed => feed.crossed === true).map(feed => feed.instrument);
  const staleFeeds = (strategy.feeds || []).filter(feed => feed.stale === true).map(feed => feed.instrument);
  const gappedFeeds = (strategy.feeds || []).filter(feed => feed.gapped === true).map(feed => feed.instrument);
  const unseededFeeds = requiredBooks
    .filter(feed => feed.valid === false && feed.stale !== true && feed.crossed !== true && feed.gapped !== true)
    .map(feed => feed.instrument);
  const feedsBadge = strategy.feeds_valid === false
    ? crossedFeeds.length > 0
      ? `<span class="mode-badge warn" title="Best bid above best ask on ${escapeHtml(crossedFeeds.join(", "))}; orders cancelled until it uncrosses">crossed</span>`
      : staleFeeds.length > 0
      ? `<span class="mode-badge warn" title="Data arriving too old on ${escapeHtml(staleFeeds.join(", "))}; orders cancelled until it is fresh">stale</span>`
      : gappedFeeds.length > 0
      ? `<span class="mode-badge warn" title="Messages lost on the way from the recorder on ${escapeHtml(gappedFeeds.join(", "))}; orders cancelled until the hold runs out">gapped</span>`
      : `<span class="mode-badge warn" title="Waiting for a snapshot on ${escapeHtml(unseededFeeds.join(", ") || "a feed")}">unseeded</span>`
    : "";
  const row = `<tr class="strategy-row${logSelected ? " selected-log" : ""}">
    <td class="col-strategy">
      <div class="strategy-identity">
        <span class="strategy-title" title="${id}">${escapeHtml(strategyDisplayName(strategy.strategy_id))}</span>
      </div>
    </td>
    <td><span class="telemetry-badge ${telemetry.className}" title="${escapeHtml(telemetry.title)}">${escapeHtml(telemetry.label)}</span></td>
    <td class="col-state">
      <div class="strategy-identity">
        <span class="mode-badge${strategy.mode === "Stopped" ? " stopped" : ""}">${escapeHtml(strategy.mode === "ReducePosition" ? "Reduce" : strategy.mode)}</span>
        ${feedsBadge}
      </div>
    </td>
    <td class="col-controls">
      <div class="strategy-row-controls">
        <select data-strategy-id="${id}" data-strategy-control="mode" aria-label="Mode"${viewerReadOnly ? ' disabled title="Run mode cannot be changed in read-only mode"' : busy}>
          ${["Normal", "ReducePosition", "Stopped"].map(mode => `<option value="${mode}"${draft.mode === mode ? " selected" : ""}>${mode === "ReducePosition" ? "Reduce" : mode}</option>`).join("")}
        </select>
        <button type="button" class="${detailsOpen ? "active" : ""}" data-strategy-id="${id}" data-strategy-action="details" aria-label="Details" title="Details" aria-expanded="${detailsOpen}"><svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v6"/><circle cx="12" cy="7" r="1" fill="currentColor" stroke="none"/></svg></button>
        <button type="button" class="${laddersVisible ? "active" : ""}" aria-label="Ladder" aria-pressed="${laddersVisible}" data-strategy-id="${id}" data-strategy-action="ladder" title="Ladder"${instruments.length > 0 ? "" : " disabled"}><svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24"><path fill="var(--ask)" d="M13 2h9v2h-9zM13 6h7v2h-7zM13 10h5v2h-5z"/><path fill="var(--bid)" d="M6 13h5v2H6zM4 17h7v2H4zM2 21h9v2H2z"/></svg></button>
        <button type="button" class="${strategy.strategy_id === chartStrategyId ? "active" : ""}" aria-label="Chart" aria-pressed="${strategy.strategy_id === chartStrategyId}" data-strategy-id="${id}" data-strategy-action="chart" title="Chart"><svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M3 3v18h18M6 16l5-6 4 3 6-8"/></svg></button>
      </div>
    </td>
    <td class="col-log">
      <button type="button" class="${logSelected ? "active" : ""}" aria-label="Log" aria-pressed="${logSelected}" title="Log" data-strategy-id="${id}" data-strategy-action="log"><svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M6 3h9l4 4v14H6zM14 3v5h5M9 12h7M9 16h7"/></svg></button>
    </td>
    <td class="col-instruments">${instruments.map(instrument => `<div>${escapeHtml(instrument)}</div>`).join("")}</td>
    <td class="num${pnlClass}">${escapeHtml(finiteOrNull(strategy.pnl)?.toFixed(2) ?? "")}</td>
    <td class="num">${renderStrategyPositions(strategy, instruments)}</td>
    <td class="num">${fairValue}</td>
    <td class="num">${renderFairValueMidpointEma(strategy)}</td>
    <td class="num">${(strategy.active_orders || []).length}</td>
    <td class="num">${escapeHtml(formatInteger(strategy.submit_actions_sent ?? 0))}/${escapeHtml(formatInteger(strategy.cancel_actions_sent ?? 0))}</td>
    <td class="num">${escapeHtml(formatInteger(strategy.fills ?? 0))}</td>
    <td class="num">${escapeHtml(formatInteger(strategy.rejects))}</td>
    <td class="num">${escapeHtml(formatInteger(strategy.cancel_rejects))}</td>
    <td class="num">${escapeHtml(formatRounded(strategy.fill_volume_quote ?? 0))}</td>
    <td class="num col-errors${strategyErrorCounts.get(strategy.strategy_id) > 0 ? " has-errors" : ""}">${strategyErrorCounts.get(strategy.strategy_id) || 0}</td>
    <td class="num">${escapeHtml(formatRounded(strategy.gas_spent_mon))}</td>
    ${MARKOUT_HORIZONS_SECONDS.map(seconds => renderMarkoutCell(strategy, seconds)).join("")}
  </tr>`;
  return detailsOpen ? row + renderStrategyDetailRow(strategy, draft, telemetry, busy) : row;
}

/// The bot rounds markouts to cents. A strategy built before markouts sends
/// none, which shows blank and sorts last.
function strategyMarkout(strategy, seconds) {
  return markoutNetOfFees((strategy.markouts || []).find(entry => entry.horizon_seconds === seconds));
}

/// A horizon's markout net of the fees of the fills in it, as the server's
/// chart history keeps it (`ViewerStrategyMarkout::net_quote`). A bot from
/// before fees were counted sends none, so its markout shows before fees.
function markoutNetOfFees(entry) {
  const markout = finiteOrNull(entry?.markout_quote);
  if (markout == null) return null;
  return Math.round((markout - (finiteOrNull(entry.fee_quote) ?? 0)) * 100) / 100;
}

function renderMarkoutCell(strategy, seconds) {
  const markout = strategyMarkout(strategy, seconds);
  const sign = markout == null || markout === 0 ? "" : markout > 0 ? " pnl-positive" : " pnl-negative";
  return `<td class="num${sign}">${escapeHtml(markout?.toFixed(2) ?? "")}</td>`;
}

/// Every strategy ID starts with `Strategy:`, so the grid leaves it off.
function strategyDisplayName(strategyId) {
  return String(strategyId).replace(/^Strategy:/, "");
}

function initialStrategyId(param) {
  const value = new URLSearchParams(window.location.search).get(param) || "";
  return value ? `Strategy:${strategyDisplayName(value)}` : "";
}

// Instruments trade in different units, so each position is shown on its own
// rather than summed, one line per instrument so it reads across from the
// Instruments column.
function renderStrategyPositions(strategy, instruments) {
  const positions = new Map((strategy.positions || [])
    .map(position => [canonicalInstrument(position.instrument), position.position]));
  return instruments
    .map(instrument => `<div>${escapeHtml(formatMaybeNumber(positions.get(instrument) ?? 0))}</div>`)
    .join("");
}

// One block per venue's wallet; strategies built before multi-venue send
// only `wallet`.
function renderWalletRisk(strategy) {
  const wallets = strategy.wallets && strategy.wallets.length ? strategy.wallets : [strategy.wallet];
  return wallets.map(renderWallet).join("");
}

function renderWallet(wallet) {
  if (!wallet || !wallet.address) {
    return '<div class="wallet-risk muted">Wallet information unavailable</div>';
  }
  const chain = instrumentChain(wallet.instrument);
  // Exchanges report an account label rather than an on-chain address.
  const address = escapeHtml(wallet.address);
  const account = chain.address && /^0x[0-9a-fA-F]{40}$/.test(wallet.address)
    ? `<a class="wallet-address" href="${chain.address}${address}" target="_blank" rel="noopener noreferrer">${address}</a>`
    : `<span class="metric-value">${address}</span>`;
  const sampled = Number(wallet.updated_unix_ms);
  const stale = !sampled || currentViewerUnixMs() - sampled > 90000;
  const unavailable = Boolean(wallet.error) || stale;
  const balances = (wallet.balances || []).map(balance => `<div class="metric">
    <span class="metric-label">${escapeHtml(balance.asset)} · ${escapeHtml(balance.kind)}</span>
    <span class="metric-value">${unavailable ? "unavailable" : escapeHtml(balance.amount)}</span>
  </div>`).join("");
  return `<div class="wallet-risk">
    <div class="metric"><span class="metric-label">Wallet${wallet.instrument ? " · " + escapeHtml(wallet.instrument) : ""}</span>
      ${account}
    </div>
    ${balances}
    ${wallet.deposit_value ? `<div class="metric">
      <span class="metric-label">Deposit value (${escapeHtml(wallet.deposit_value.currency)})</span>
      <span class="metric-value">${unavailable || !Number.isFinite(wallet.deposit_value.amount) ? "unavailable" : escapeHtml(formatMaybeNumber(wallet.deposit_value.amount))}</span>
    </div>` : ""}
    ${wallet.native_balance != null ? `<div class="metric">
      <span class="metric-label">${chain.gas} balance (gas)</span>
      <span class="metric-value">${unavailable ? "unavailable" : escapeHtml(formatMaybeNumber(wallet.native_balance))}</span>
    </div>` : ""}
    <span class="muted wallet-update">${unavailable ? (sampled ? "Balances unavailable · last update " + new Date(sampled).toISOString() : wallet.error ? "Balances unavailable" : "Waiting for balances")
      : "Updated " + new Date(sampled).toISOString().slice(11, 19) + " UTC"}</span>
  </div>`;
}

function renderStrategyDetailRow(strategy, draft, telemetry, busy) {
  const id = escapeHtml(strategy.strategy_id);
  const actors = sortRows(strategy.actors || [], ACTOR_SORT_VALUES, actorSort).map(actor => `<tr>
    <td>${escapeHtml(actor.actor_id)}</td>
    <td>${escapeHtml(actor.instrument)}</td>
    <td>${escapeHtml(actor.valuation)}</td>
    <td>${actor.fair_value_is_valid ? formatMaybePrice(actor.fair_value_number) : "invalid"}</td>
  </tr>`).join("");
  return `<tr class="strategy-detail-row">
    <td colspan="${STRATEGY_GRID_COLUMNS}">
      ${renderWalletRisk(strategy)}
      <div class="strategy-risk-row">
      <div class="strategy-metrics">
        ${metric("Seq", formatInteger(strategy.sequence))}
        ${metric("Last Seen", telemetry.ageLabel)}
        ${metric("High Water", formatMaybeNumber(strategy.high_water_mark))}
        ${metric("Drawdown", formatMaybeNumber(strategy.drawdown))}
      </div>
      <div class="strategy-controls">
        <div class="strategy-control">
          <label>Drawdown Reduce</label>
          <input type="number" step="any" inputmode="decimal" value="${escapeHtml(draft.drawdown_reduce)}" data-strategy-id="${id}" data-strategy-control="drawdown_reduce">
        </div>
        <div class="strategy-control">
          <label>Drawdown Shutdown</label>
          <input type="number" step="any" inputmode="decimal" value="${escapeHtml(draft.drawdown_shutdown)}" data-strategy-id="${id}" data-strategy-control="drawdown_shutdown">
        </div>
        <button type="button" data-strategy-id="${id}" data-strategy-action="set-drawdown"${busy}>Apply</button>
        <button type="button" data-strategy-id="${id}" data-strategy-action="reset-hwm"${busy}>Reset HWM</button>
      </div>
      </div>
      ${actors ? `<table class="actor-table">
        <thead><tr>${[["actor", "Actor"], ["instrument", "Instrument"], ["valuation", "Valuation"], ["fair_value", "Fair Value"]]
          .map(([key, label]) => `<th${sortAttributes(actorSort, key)}><button type="button" class="sort-button" data-actor-sort="${key}">${label}</button></th>`)
          .join("")}</tr></thead>
        <tbody>${actors}</tbody>
      </table>` : ""}
    </td>
  </tr>`;
}

/// The instruments a strategy trades are the ones its Actors quote, plus
/// any it holds a position in, so no position goes unlisted.
function strategyInstruments(strategy) {
  const instruments = [
    ...(strategy.actors || []).map(actor => actor.instrument),
    ...(strategy.positions || []).map(position => position.instrument),
  ];
  return Array.from(new Set(instruments.map(canonicalInstrument).filter(Boolean))).sort();
}

function strategyLaddersVisible(instruments) {
  return instruments.length > 0 && instruments.every(instrument => ladders.has(instrument));
}

function syncStrategyLadderButtons() {
  for (const button of els.strategyPanel.querySelectorAll('[data-strategy-action="ladder"]')) {
    const strategy = strategies.get(button.dataset.strategyId);
    const instruments = strategy ? strategyInstruments(strategy) : [];
    const visible = strategyLaddersVisible(instruments);
    button.classList.toggle("active", visible);
    button.setAttribute("aria-pressed", String(visible));
    button.title = "Ladder";
  }
}

/// Close all visible strategy ladders, or show any that are missing.
function toggleStrategyLadders(strategyId) {
  const strategy = strategies.get(strategyId);
  if (!strategy) return;
  const instruments = strategyInstruments(strategy);
  const visible = strategyLaddersVisible(instruments);
  for (const instrument of instruments) {
    if (visible) ladders.delete(instrument);
    else ladders.add(instrument);
  }
  syncUrlParams();
  renderLadders();
}

/// Pressing Log on the strategy already showing collapses the viewer.
async function selectLogStrategy(strategyId) {
  logStrategyId = strategyId === logStrategyId ? "" : strategyId;
  if (logStrategyId) {
    strategyErrorCounts.delete(logStrategyId);
    pendingRejects.delete(logStrategyId);
  }
  logLines = [];
  // A stale request must not repopulate a viewer the user just closed.
  logRequestToken += 1;
  syncUrlParams();
  renderStrategyPanel({ force: true });
  renderLog();
  await loadLogHistory();
}

/// `stale` holds the lines shown before a reconnect. The viewer may have
/// restarted, and a new process numbers its lines from 1 again.
async function loadLogHistory(stale = new Set()) {
  if (!logStrategyId) return;
  const strategyId = logStrategyId;
  const token = ++logRequestToken;
  try {
    const response = await fetch(`/strategy-log?strategy_id=${encodeURIComponent(strategyId)}`);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const body = await response.json();
    if (token !== logRequestToken || strategyId !== logStrategyId) return;
    // Lines that streamed in while the request was out are newer than its last line.
    const history = body.lines || [];
    const lastId = history.length > 0 ? history[history.length - 1].id : 0;
    logLines = history.concat(logLines.filter(line => !stale.has(line) && line.id > lastId)).slice(-LOG_LINE_LIMIT);
    renderLog();
  } catch (error) {
    if (token !== logRequestToken) return;
    els.logBody.innerHTML = `<div class="log-empty">Failed to load log: ${escapeHtml(String(error))}</div>`;
  }
}

/// Pressing Chart on the strategy already charted closes the chart.
async function selectChartStrategy(strategyId) {
  chartStrategyId = strategyId === chartStrategyId ? "" : strategyId;
  chartHistory = null;
  chartLatest = null;
  chartHover = null;
  chartRequestToken += 1;
  syncUrlParams();
  updatePanelVisibility();
  renderStrategyPanel({ force: true });
  renderChartPanel();
  await loadChartHistory();
}

async function loadChartHistory() {
  if (!chartStrategyId) return;
  const strategyId = chartStrategyId;
  const token = ++chartRequestToken;
  try {
    const response = await fetch(`/strategy-history?strategy_id=${encodeURIComponent(strategyId)}`);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const body = await response.json();
    if (token !== chartRequestToken || strategyId !== chartStrategyId) return;
    chartHistory = body;
    chartLatest = null;
    // A status that arrived while the request was out is newer than its
    // last point. One from another run is left to the next status, so a
    // mismatch cannot loop back into another load.
    const strategy = strategies.get(strategyId);
    if (strategy?.session_id === body.session_id) appendChartStatus(strategy);
    renderChartPanel();
  } catch (error) {
    if (token !== chartRequestToken) return;
    els.chartBody.innerHTML = `<div class="chart-empty">Failed to load history: ${escapeHtml(String(error))}</div>`;
  }
}

/// What the strategy's markouts are marked to, as the bot reports it: each
/// signal once, with its instruments when there are several signals. Empty
/// from a bot that predates reporting it.
function markoutMarkLabel(strategy) {
  const instrumentsBySignal = new Map();
  for (const [instrument, signal] of Object.entries(strategy?.pnl_mark_signals || {})) {
    instrumentsBySignal.set(signal, [...(instrumentsBySignal.get(signal) || []), instrument]);
  }
  if (instrumentsBySignal.size === 0) return "";
  const marks = [...instrumentsBySignal].map(([signal, instruments]) =>
    (instrumentsBySignal.size === 1 ? signal : `${signal} (${instruments.join(", ")})`));
  return `marked to ${marks.join("; ")}`;
}

function chartPointFromStatus(strategy, horizons) {
  const markouts = strategy.markouts || [];
  return {
    timestamp_ns: Number(strategy.timestamp_ns),
    pnl: finiteOrNull(strategy.pnl),
    drawdown: finiteOrNull(strategy.drawdown),
    markouts: horizons.map(seconds =>
      markoutNetOfFees(markouts.find(entry => entry.horizon_seconds === seconds))),
  };
}

/// Sample a live status into the open chart the way the server does: one
/// point per interval, coarsening past the capacity. A new session starts
/// the chart over from the server, which has already started that run's
/// history at its finest interval.
function appendChartStatus(strategy) {
  if (!chartHistory) return;
  if (strategy.session_id !== chartHistory.session_id) {
    chartHistory = null;
    chartLatest = null;
    scheduleChartRender();
    loadChartHistory();
    return;
  }
  const point = chartPointFromStatus(strategy, chartHistory.horizons_seconds);
  const last = chartHistory.points[chartHistory.points.length - 1];
  const intervalNs = Number(chartHistory.sample_interval_ms || 5000) * 1e6;
  if (!last || point.timestamp_ns >= Number(last.timestamp_ns) + intervalNs) {
    chartHistory.points.push(point);
    // Coarsen as the server does, so a tab left open holds no more than a
    // reload would: every other point from the first, at twice the interval.
    if (chartHistory.points.length > Number(chartHistory.capacity)) {
      chartHistory.points = chartHistory.points.filter((_, index) => index % 2 === 0);
      chartHistory.sample_interval_ms = Number(chartHistory.sample_interval_ms || 5000) * 2;
    }
    chartLatest = null;
  } else if (point.timestamp_ns > Number(last.timestamp_ns)) {
    chartLatest = point;
  }
  scheduleChartRender();
}

/// A horizon keeps its colour whichever horizons a bot build reports, so
/// the 1s line does not change colour when a build adds the at-fill one.
function markoutSeriesClass(seconds) {
  const index = MARKOUT_HORIZONS_SECONDS.indexOf(Number(seconds));
  return `chart-series-${index >= 0 ? index + 1 : MARKOUT_HORIZONS_SECONDS.length}`;
}

function chartPoints() {
  if (!chartHistory) return [];
  return chartLatest ? chartHistory.points.concat([chartLatest]) : chartHistory.points;
}

/// Statuses arrive several times a second; redraw at most once a second.
function scheduleChartRender() {
  if (chartRenderTimer != null) return;
  chartRenderTimer = window.setTimeout(() => {
    chartRenderTimer = null;
    renderChartPanel();
  }, 1000);
}

function renderChartPanel() {
  if (!chartStrategyId) {
    els.chartBody.innerHTML = "";
    return;
  }
  els.chartTitle.textContent = `${strategyDisplayName(chartStrategyId)} · this run`;
  if (!chartHistory) {
    els.chartBody.innerHTML = `<div class="chart-empty">Loading history…</div>`;
    return;
  }
  const points = chartPoints();
  if (points.length < 2) {
    const seconds = Math.round(Number(chartHistory.sample_interval_ms || 5000) / 1000);
    els.chartBody.innerHTML = `<div class="chart-empty">Collecting data: the viewer keeps a point every ${seconds}s of this run.</div>`;
    return;
  }
  const width = Math.max(320, els.chartBody.clientWidth - 24);
  const xDomain = [Number(points[0].timestamp_ns) / 1e6, Number(points[points.length - 1].timestamp_ns) / 1e6];
  const horizons = chartHistory.horizons_seconds || [];
  const latest = points[points.length - 1];
  const since = formatLogTime(points[0].timestamp_ns).slice(0, 8);
  const pnlSvg = renderLineChartSvg({
    width,
    xDomain,
    chart: "pnl",
    series: [{ className: "chart-pnl", values: chartValues(points, point => point.pnl) }],
    ariaLabel: "PnL over this run",
  });
  const markoutSvg = horizons.length > 0
    ? renderLineChartSvg({
      width,
      xDomain,
      chart: "markout",
      series: horizons.map((_, index) => ({
        className: markoutSeriesClass(horizons[index]),
        values: chartValues(points, point => point.markouts[index]),
      })),
      ariaLabel: "Cumulative markout net of fees by horizon over this run",
    })
    : `<div class="chart-empty">This strategy reports no markouts.</div>`;
  const legend = horizons.map((seconds, index) => `<span class="chart-legend-item">
      <span class="chart-swatch ${markoutSeriesClass(seconds)}"></span>${escapeHtml(markoutHorizonLabel(seconds))}
      <span class="chart-legend-value">${escapeHtml(formatChartValue(latest.markouts[index]))}</span>
    </span>`).join("");
  els.chartBody.innerHTML = `
    <div class="chart-block">
      <div class="chart-heading"><span>PnL</span><span class="chart-legend-value">${escapeHtml(formatChartValue(latest.pnl))}</span><span class="muted">since ${escapeHtml(since)}</span></div>
      ${pnlSvg}
    </div>
    <div class="chart-block">
      <div class="chart-heading"><span>Cumulative markout, net of fees</span><span class="muted">${escapeHtml(markoutMarkLabel(strategies.get(chartStrategyId)))}</span><div class="chart-legend">${legend}</div></div>
      ${markoutSvg}
    </div>
    <div class="chart-tooltip" hidden></div>`;
  if (chartHover) renderChartHoverLayer();
}

function renderChartHoverLayer() {
  const tooltip = els.chartBody.querySelector(".chart-tooltip");
  const points = chartPoints();
  const index = chartHover ? nearestPointIndex(points, chartHover.t) : -1;
  if (index < 0) {
    for (const group of els.chartBody.querySelectorAll(".chart-hover")) group.innerHTML = "";
    if (tooltip) tooltip.hidden = true;
    return;
  }
  const point = points[index];
  const t = Number(point.timestamp_ns) / 1e6;
  const horizons = chartHistory.horizons_seconds || [];
  for (const svg of els.chartBody.querySelectorAll(".chart-svg")) {
    const values = svg.dataset.chart === "pnl"
      ? [{ className: "chart-pnl", v: point.pnl }]
      : horizons.map((_, i) => ({ className: markoutSeriesClass(horizons[i]), v: point.markouts[i] }));
    svg.querySelector(".chart-hover").innerHTML = renderChartHover(svg, t, values);
  }
  if (!tooltip) return;
  tooltip.innerHTML = `<div class="chart-tooltip-time">${escapeHtml(formatLogTime(point.timestamp_ns).slice(0, 8))}</div>
    <div class="chart-tooltip-row"><span>PnL</span><span>${escapeHtml(formatChartValue(point.pnl))}</span></div>
    ${horizons.map((seconds, i) => `<div class="chart-tooltip-row"><span><span class="chart-swatch ${markoutSeriesClass(seconds)}"></span>MO ${escapeHtml(markoutHorizonLabel(seconds))}</span><span>${escapeHtml(formatChartValue(point.markouts[i]))}</span></div>`).join("")}`;
  tooltip.hidden = false;
  const box = els.chartBody.getBoundingClientRect();
  const x = chartHover.clientX - box.left;
  const flip = x > box.width - 200;
  tooltip.style.left = `${flip ? x - tooltip.offsetWidth - 12 : x + 12}px`;
  const y = chartHover.clientY - box.top;
  const above = y + tooltip.offsetHeight + 12 > box.height;
  tooltip.style.top = `${above ? y - tooltip.offsetHeight - 12 : y + 12}px`;
}

els.chartBody.addEventListener("pointermove", event => {
  const svg = event.target.closest(".chart-svg");
  if (!svg) return;
  const rect = svg.getBoundingClientRect();
  const left = Number(svg.dataset.left);
  const right = Number(svg.dataset.right);
  const t0 = Number(svg.dataset.t0);
  const t1 = Number(svg.dataset.t1);
  const x = Math.min(right, Math.max(left, event.clientX - rect.left));
  chartHover = {
    t: t0 + ((x - left) / Math.max(1, right - left)) * (t1 - t0),
    clientX: event.clientX,
    clientY: event.clientY,
  };
  renderChartHoverLayer();
});
els.chartBody.addEventListener("pointerleave", () => {
  chartHover = null;
  renderChartHoverLayer();
});
els.chartClose.addEventListener("click", () => selectChartStrategy(chartStrategyId));
window.addEventListener("resize", () => {
  if (chartStrategyId) renderChartPanel();
});

function applyStrategyLog(update) {
  const lines = update.lines || [];
  if (update.strategy_id !== logStrategyId) {
    const delta = errorCountDelta(update.strategy_id, lines);
    if (delta !== 0) {
      strategyErrorCounts.set(update.strategy_id,
        (strategyErrorCounts.get(update.strategy_id) || 0) + delta);
      if (els.strategiesPanel.open) renderStrategyPanel();
    }
    return;
  }
  logLines = logLines.concat(lines).slice(-LOG_LINE_LIMIT);
  const shown = lines.filter(logLineVisible);
  if (shown.length === 0) return;
  els.logBody.querySelector(".log-empty")?.remove();
  els.logBody.insertAdjacentHTML("beforeend", shown.map(renderLogLine).join(""));
  while (els.logBody.childElementCount > LOG_LINE_LIMIT) {
    els.logBody.firstElementChild.remove();
  }
  if (els.logFollow.checked) scrollLogToEnd();
}

function renderLog() {
  updatePanelVisibility();
  if (!logStrategyId) {
    els.logTitle.textContent = "Log";
    els.logBody.innerHTML = "";
    return;
  }
  els.logTitle.textContent = `Log · ${logStrategyId}`;
  const shown = logLines.filter(logLineVisible);
  els.logBody.innerHTML = shown.length > 0
    ? shown.map(renderLogLine).join("")
    : `<div class="log-empty">No ${els.logErrorsOnly.checked ? "errors" : "log lines"} yet for ${escapeHtml(logStrategyId)}</div>`;
  if (els.logFollow.checked) scrollLogToEnd();
}

function logLineVisible(line) {
  if (line.feed_status && !feedStatusShown(line)) return false;
  return !els.logErrorsOnly.checked || line.level === "error" || line.level === "warn";
}

/// Most feed problems have a line of their own that says more, so their
/// statuses are left out. A missing book often has none: show when a feed
/// loses its book, and when it is next valid.
function feedStatusShown(line) {
  if (!line.feed_status.valid) return line.feed_status.problems.includes("unseeded");
  for (let index = logLines.lastIndexOf(line) - 1; index >= 0; index -= 1) {
    const before = logLines[index];
    // Every feed starts a session without a book.
    if (before.kind === "new_session") return true;
    if (!before.feed_status || before.instrument !== line.instrument) continue;
    if (before.feed_status.valid) return false;
    if (before.feed_status.problems.includes("unseeded")) return true;
  }
  return true;
}

// Order actions take the book's own side colours, so a bid reads the same in
// the log as in the ladder. Fills keep their own colour; everything else falls
// back to its level.
const LOG_SIDE_CLASS = {
  "ack:buy": "log-bid",
  "ack:sell": "log-ask",
  "cancel_ack:buy": "log-bid",
  "cancel_ack:sell": "log-ask",
  "modify_ack:buy": "log-bid",
  "modify_ack:sell": "log-ask",
  "expired:buy": "log-bid",
  "expired:sell": "log-ask",
  "submit:buy": "log-bid",
  "submit:sell": "log-ask",
  "cancel:buy": "log-bid",
  "cancel:sell": "log-ask",
  "modify:buy": "log-bid",
  "modify:sell": "log-ask",
  "fill:buy": "log-fill",
  "fill:sell": "log-fill",
};

function renderLogLine(line) {
  const kindClass = LOG_SIDE_CLASS[`${line.kind}:${line.side}`];
  const title = [
    line.internal_order_id ? `order ${line.internal_order_id}` : "",
    line.transaction_hash ? `tx ${line.transaction_hash}` : "",
  ].filter(Boolean).join("\n");
  const classes = `log-line log-${escapeHtml(line.level)}${kindClass ? ` ${kindClass}` : ""}`;
  return `<div class="${classes}"${title ? ` title="${escapeHtml(title)}"` : ""}>
    <span class="log-time">${escapeHtml(formatLogTime(line.timestamp_ns))}</span><span class="log-text">${escapeHtml(OrderLog.text(line))}</span>${renderLogTx(line.transaction_hash, line.instrument)}
  </div>`;
}

function renderLogTx(hash, instrument) {
  const explorer = instrumentChain(instrument).tx;
  if (!explorer || !/^0x[0-9a-fA-F]{64}$/.test(hash ?? "")) return `<span class="log-tx"></span>`;
  return `<a class="log-tx" href="${explorer}${hash}" target="_blank" rel="noopener noreferrer">${hash.slice(0, 10)}…</a>`;
}

function formatLogTime(timestampNs) {
  const ms = Number(timestampNs) / 1e6;
  if (!Number.isFinite(ms) || ms <= 0) return "";
  const date = new Date(ms);
  const pad = (value, width = 2) => String(value).padStart(width, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`;
}

function scrollLogToEnd() {
  els.logBody.scrollTop = els.logBody.scrollHeight;
}

function metric(label, value) {
  return `<div class="metric"><div class="metric-label">${escapeHtml(label)}</div><div class="metric-value">${escapeHtml(value)}</div></div>`;
}

function strategyTelemetryStatus(strategy) {
  const received = Number(strategy.received_unix_ms ?? 0);
  if (!Number.isFinite(received) || received <= 0) {
    return {
      label: "Unknown",
      className: "telemetry-unknown",
      ageLabel: "unknown",
      title: "No strategy telemetry receive time",
    };
  }
  const ageMs = Math.max(0, currentViewerUnixMs() - received);
  const ageLabel = ageMs < 1000 ? "just now" : `${formatDuration(ageMs)} ago`;
  if (ageMs <= STRATEGY_STALE_MS) {
    return {
      label: "Online",
      className: "telemetry-online",
      ageLabel,
      title: `Strategy telemetry received ${ageLabel}`,
    };
  }
  if (ageMs <= STRATEGY_OFFLINE_MS) {
    return {
      label: "Stale",
      className: "telemetry-stale",
      ageLabel,
      title: `Strategy telemetry received ${ageLabel}`,
    };
  }
  return {
    label: "Offline",
    className: "telemetry-offline",
    ageLabel,
    title: `Strategy telemetry received ${ageLabel}`,
  };
}

function currentViewerUnixMs() {
  return Date.now() - viewerClockOffsetMs;
}

function updateStrategyDraftField(strategyId, field, value) {
  const draft = draftForStrategy(strategyId);
  draft[field] = value;
  draft.dirty = { ...(draft.dirty || {}), [field]: true };
  strategyControlDrafts.set(strategyId, draft);
}

function syncStrategyDraft(strategy) {
  const fresh = draftFromStrategyStatus(strategy);
  const existing = strategyControlDrafts.get(strategy.strategy_id);
  if (!existing) {
    strategyControlDrafts.set(strategy.strategy_id, fresh);
    return;
  }
  const dirty = existing.dirty || {};
  strategyControlDrafts.set(strategy.strategy_id, {
    mode: dirty.mode ? existing.mode : fresh.mode,
    drawdown_reduce: dirty.drawdown_reduce ? existing.drawdown_reduce : fresh.drawdown_reduce,
    drawdown_shutdown: dirty.drawdown_shutdown ? existing.drawdown_shutdown : fresh.drawdown_shutdown,
    dirty,
  });
}

function draftFromStrategyStatus(strategy) {
  return {
    mode: settableMode(strategy.mode),
    drawdown_reduce: String(strategy.drawdown_reduce ?? ""),
    drawdown_shutdown: String(strategy.drawdown_shutdown ?? ""),
    dirty: {},
  };
}

function draftForStrategy(strategyId) {
  const strategy = strategies.get(strategyId) || {};
  if (!strategyControlDrafts.has(strategyId)) {
    syncStrategyDraft(strategy);
  }
  return strategyControlDrafts.get(strategyId) || draftFromStrategyStatus(strategy);
}

function settableMode(mode) {
  if (mode === "ReducePosition" || mode === "ReducePositionPaused" || mode === "ReducePositionOutsideTradingHours") {
    return "ReducePosition";
  }
  if (mode === "Stopped") return "Stopped";
  return "Normal";
}

/// null when a field is blank or not a number, since Number("") is 0 and 0 turns a limit off.
function drawdownParamsFromDraft(draft) {
  const values = [draft.drawdown_reduce, draft.drawdown_shutdown].map(value => String(value ?? "").trim());
  if (values.some(value => value === "" || !Number.isFinite(Number(value)))) return null;
  return { drawdown_reduce: Number(values[0]), drawdown_shutdown: Number(values[1]) };
}

async function sendStrategyControl(strategyId, payload) {
  if (strategyControlBusy.has(strategyId)) return;
  strategyControlBusy.add(strategyId);
  renderStrategyPanel();
  const appliedFields = strategyControlFieldsForPayload(payload);
  let accepted = false;
  try {
    const headers = { "Content-Type": "application/json" };
    if (viewerControlToken) {
      headers["X-Control-Token"] = viewerControlToken;
    }
    const response = await fetch("/strategy-control", {
      method: "POST",
      headers,
      body: JSON.stringify({ strategy_id: strategyId, ...payload }),
    });
    const body = await parseControlResponse(response);
    if (body.status) {
      body.status.received_unix_ms = currentViewerUnixMs();
      strategies.set(body.status.strategy_id, body.status);
    }
    accepted = response.ok && body.accepted;
    if (!accepted) {
      window.alert(body.message || "strategy control rejected");
    } else {
      clearStrategyDraftDirtyFields(strategyId, appliedFields);
      if (body.status) {
        syncStrategyDraft(body.status);
      }
    }
  } catch (error) {
    window.alert(String(error));
  } finally {
    strategyControlBusy.delete(strategyId);
    if (!accepted && payload.command === "set_mode") {
      // The menu only sends when its value changes, so it has to go back to
      // the strategy's own mode before the same one can be picked again.
      clearStrategyDraftDirtyFields(strategyId, ["mode"]);
      syncStrategyDraft(strategies.get(strategyId));
      // In place, because a redraw waits while any input has the focus.
      const menu = els.strategyPanel.querySelector(`select[data-strategy-id="${CSS.escape(strategyId)}"]`);
      if (menu) menu.value = draftForStrategy(strategyId).mode;
    }
    render();
  }
}

async function parseControlResponse(response) {
  const text = await response.text();
  if (!text.trim()) {
    return { accepted: response.ok, message: response.statusText || `HTTP ${response.status}` };
  }
  try {
    return JSON.parse(text);
  } catch (_) {
    return { accepted: false, message: text.trim() || response.statusText || `HTTP ${response.status}` };
  }
}

function strategyControlFieldsForPayload(payload) {
  if (payload.command === "set_mode") return ["mode"];
  if (payload.command === "set_drawdown_params") return ["drawdown_reduce", "drawdown_shutdown"];
  return [];
}

function clearStrategyDraftDirtyFields(strategyId, fields) {
  const draft = strategyControlDrafts.get(strategyId);
  if (!draft || fields.length === 0) return;
  const dirty = { ...(draft.dirty || {}) };
  for (const field of fields) {
    delete dirty[field];
  }
  draft.dirty = dirty;
  strategyControlDrafts.set(strategyId, draft);
}

function renderStatus() {
  const label = latestStatus.connection || "unknown";
  els.statusText.textContent = `${label}: ${latestStatus.message || ""}`;
  els.statusDot.classList.toggle("connected", label === "connected");
}

const ladderMotion = new window.LadderMotion();
let ladderMotionTimer;

function strategiesForInstrument(instrument) {
  const canonical = canonicalInstrument(instrument);
  const matching = Array.from(strategies.values()).filter(strategy =>
    strategyTelemetryStatus(strategy).label === "Online" && strategyInstruments(strategy).includes(canonical));
  matching.sort((a, b) => {
    const aRun = String(a.mode || "").toLowerCase() !== "stopped" ? 0 : 1;
    const bRun = String(b.mode || "").toLowerCase() !== "stopped" ? 0 : 1;
    if (aRun !== bRun) return aRun - bRun;
    return strategyDisplayName(a.strategy_id).localeCompare(strategyDisplayName(b.strategy_id));
  });
  return matching;
}

function chosenStrategyIdForInstrument(instrument) {
  const matching = strategiesForInstrument(instrument);
  if (matching.length === 0) return null;
  const saved = selectedMarketStrategy.get(instrument);
  if (saved && matching.some(s => s.strategy_id === saved)) return saved;
  return matching[0].strategy_id;
}

function renderStrategySelector(instrument) {
  const matching = strategiesForInstrument(instrument);
  if (matching.length <= 1) return "";
  const chosen = chosenStrategyIdForInstrument(instrument);
  const opts = matching.map(s =>
    `<option value="${escapeHtml(s.strategy_id)}"${s.strategy_id === chosen ? " selected" : ""}>${escapeHtml(strategyDisplayName(s.strategy_id))}</option>`
  ).join("");
  return `<select class="market-strat-select" data-instrument="${escapeHtml(instrument)}" title="Select strategy for fair value &amp; orders">${opts}</select>`;
}

function renderLadders() {
  window.clearTimeout(ladderMotionTimer);
  // Update in place so adding/removing a ladder does not replace focused controls.
  syncStrategyLadderButtons();
  syncMarketToolbarState();
  // Keep the pressed handle, clicked buttons, open strategy dropdown, and ladder nodes stable during live updates.
  if (ladderDrag || laddersPointerDown) return;
  if (document.activeElement?.matches?.("select.market-strat-select")) {
    drawVisibleMarketCharts();
    return;
  }
  const instruments = Array.from(ladders);
  els.ladders.classList.toggle("ladders-grid", marketView === "grid" && instruments.length > 0);
  if (instruments.length === 0) {
    if (!emptyLaddersRendered) {
      els.ladders.innerHTML = `<div class="empty">0 ladders</div>`;
      emptyLaddersRendered = true;
      ladderMotion.states.clear();
      ladderMotion.tradeStates.clear();
    }
    return;
  }
  emptyLaddersRendered = false;
  if (marketView === "grid") {
    els.ladders.innerHTML = instruments.map(renderGridTile).join("");
    drawVisibleMarketCharts();
    return;
  }
  els.ladders.innerHTML = instruments.map(renderLadder).join("");
  ladderMotion.apply(els.ladders, books, formatPrice, performance.now(), currentViewerUnixMs());
  drawVisibleMarketCharts();
  const delay = ladderMotion.nextDelay();
  if (delay !== null) ladderMotionTimer = window.setTimeout(renderLadders, delay);
}

function renderGridTile(instrument) {
  const book = books.get(instrument);
  const spr = book?.spread_bps != null ? `${formatNumber(book.spread_bps, 1)}b` : "";
  const stratId = chosenStrategyIdForInstrument(instrument);
  const strat = stratId ? strategies.get(stratId) : null;
  const actor = strat ? (strat.actors || []).find(a => canonicalInstrument(a.instrument) === canonicalInstrument(instrument)) : null;
  const fv = actor && actor.fair_value_is_valid ? finiteOrNull(actor.fair_value_number) : null;
  const mid = finiteOrNull(book?.mid);
  let dMidHtml = "";
  if (fv !== null && mid !== null && mid > 0) {
    const bps = ((fv - mid) / mid) * 10000;
    dMidHtml = `<span class="grid-tile-meta ${bps >= 0 ? "pos" : "neg"}">Δ ${bps >= 0 ? "+" : ""}${bps.toFixed(1)}b</span>`;
  }
  return `<section class="grid-tile" data-instrument="${escapeHtml(instrument)}">
    <div class="grid-tile-header ladder-drag-handle" title="Drag to reorder">
      <div class="grid-tile-title">
        <span class="instrument">${escapeHtml(instrument)}</span>
        ${spr ? `<span class="grid-tile-meta">${escapeHtml(spr)}</span>` : ""}
        ${dMidHtml}
      </div>
      <div class="ladder-header-actions">
        ${renderStrategySelector(instrument)}
        <button class="remove" type="button" data-instrument="${escapeHtml(instrument)}" title="Remove" aria-label="Remove">×</button>
      </div>
    </div>
    <div class="ladder-chart-wrap" data-chart-instrument="${escapeHtml(instrument)}" data-aligned="0">
      <canvas class="market-price-canvas" data-market-canvas="${escapeHtml(instrument)}"></canvas>
      <div class="market-chart-tooltip" data-market-tip="${escapeHtml(instrument)}" hidden></div>
    </div>
  </section>`;
}

function drawVisibleMarketCharts() {
  const nowMs = currentViewerUnixMs();
  const compact = marketView === "grid";
  els.ladders.querySelectorAll("canvas[data-market-canvas]").forEach(canvas => {
    const inst = canvas.dataset.marketCanvas;
    const canonical = canonicalInstrument(inst);
    const entry = marketChartHistory.byInstrument.get(canonical);
    const wrap = canvas.closest(".ladder-chart-wrap");
    const tip = wrap?.querySelector(`[data-market-tip]`);
    const stratId = chosenStrategyIdForInstrument(inst);
    let domMapper = null;
    if (!compact) {
      const card = canvas.closest("section.ladder");
      const bookTable = card?.querySelector("table.book-table");
      domMapper = window.buildLadderRowMapper(bookTable, wrap);
    }
    window.drawMarketCanvas(canvas, tip, {
      entry,
      stratId,
      windowMs: marketWindowMs,
      nowMs,
      compact,
      hover: marketChartHover.get(inst) || null,
      formatPrice,
      formatQuantity,
      domMapper,
      showOrders: marketShowOrders,
    });
  });
}

function removeLadderFromEvent(event) {
  const button = event.target.closest("button.remove[data-instrument]");
  if (!button) return;
  event.preventDefault();
  event.stopPropagation();
  ladders.delete(button.dataset.instrument);
  syncUrlParams();
  renderLadders();
}

function ladderDensityIndex(instrument, book) {
  const canonical = canonicalInstrument(instrument);
  if (manualLadderDensity.has(canonical)) return manualLadderDensity.get(canonical);
  const tickSize = marketChartHistory.byInstrument.get(canonical)?.tickSize;
  if (!book || !tickSize || tickSize <= 0) return 0;
  const asks = book.asks || [];
  const bids = book.bids || [];
  const baseDepth = maxLevels || serverBookDepth;
  // Choose the largest readable row height that fits at least ~4 nonzero levels
  // on each side within the global `Levels` vertical budget (`baseDepth * 24px`).
  const wantIdx = Math.min(3, Math.max(0, baseDepth - 1));
  const askSpan = asks.length > 1
    ? (Number(asks[Math.min(wantIdx, asks.length - 1)].price) - Number(asks[0].price)) / tickSize
    : 0;
  const bidSpan = bids.length > 1
    ? (Number(bids[0].price) - Number(bids[Math.min(wantIdx, bids.length - 1)].price)) / tickSize
    : 0;
  const neededTicks = Math.ceil(Math.max(askSpan, bidSpan)) + 1;
  for (let i = 0; i < LADDER_DENSITIES.length; i++) {
    const fits = Math.max(baseDepth, Math.round((baseDepth * 24) / LADDER_DENSITIES[i].rowPx));
    if (fits >= neededTicks) return i;
  }
  return LADDER_DENSITIES.length - 1;
}

function renderLadder(instrument) {
  const book = books.get(instrument);
  const feed = feeds.get(instrument) || {};
  const channel = (feed.channel || "").trim();
  const meta = [
    channel && channel.toLowerCase() !== "default" ? channel : null,
    book?.publisher_sequence != null ? `seq ${book.publisher_sequence}` : null,
    book?.mid != null ? `mid ${formatPrice(book.mid)}` : null,
    book?.spread_bps != null ? `${formatNumber(book.spread_bps, 2)} bps` : null,
  ].filter(Boolean).join(" · ");
  // Until a snapshot arrives the ladder holds only what was published since
  // this viewer connected, so it reads as a thin book rather than the market.
  const unseeded = book != null && book.valid === false;
  const orderLevels = orderLevelsForInstrument(instrument);
  const fairValue = renderLadderFairValue(instrument);
  const expanded = marketView === "both" || expandedLadders.has(canonicalInstrument(instrument));
  const densityIdx = expanded ? ladderDensityIndex(instrument, book) : 0;
  const density = LADDER_DENSITIES[densityIdx];
  const body = book
    ? renderBookRows(book, orderLevels, instrument, { contiguousTicks: expanded, rowPx: density.rowPx })
    : `<div class="waiting">waiting for data</div>`;
  const innerBody = expanded
    ? `<div class="ladder-body-split" style="--level-height:${density.rowPx}px;--ladder-font-size:${density.fontPx}px">
        <div class="ladder-chart-pane">
          <div class="ladder-chart-wrap" data-chart-instrument="${escapeHtml(instrument)}" data-aligned="1">
            <canvas class="market-price-canvas" data-market-canvas="${escapeHtml(instrument)}"></canvas>
            <div class="market-chart-tooltip" data-market-tip="${escapeHtml(instrument)}" hidden></div>
          </div>
        </div>
        ${body}
      </div>`
    : body;
  const zoomControls = expanded
    ? `<div class="ladder-zoom-group" role="group" aria-label="Ladder row density">
        <button class="ladder-zoom-btn" type="button" data-ladder-zoom="1" data-instrument="${escapeHtml(instrument)}"${densityIdx >= LADDER_DENSITIES.length - 1 ? " disabled" : ""} title="Shrink rows to show more ticks">−</button>
        <button class="ladder-zoom-btn" type="button" data-ladder-zoom="-1" data-instrument="${escapeHtml(instrument)}"${densityIdx <= 0 ? " disabled" : ""} title="Enlarge rows to show fewer ticks">+</button>
      </div>`
    : "";
  return `<section class="ladder${unseeded ? " unseeded" : ""}${expanded ? " expanded" : ""}" data-instrument="${escapeHtml(instrument)}">
    <div class="ladder-header">
      <div class="instrument ladder-drag-handle" title="Drag to reorder ladders">${escapeHtml(instrument)}</div>
      <div class="ladder-header-actions">
        ${expanded ? renderStrategySelector(instrument) : ""}
        ${zoomControls}
        <button class="ladder-expand-btn${expanded ? " active" : ""}" type="button" data-expand-ladder="${escapeHtml(instrument)}" aria-pressed="${expanded}" title="${expanded ? "Hide chart" : "Show live price &amp; order-lifetime chart"}">Chart</button>
        <button class="remove" type="button" data-instrument="${escapeHtml(instrument)}" title="Remove ladder" aria-label="Remove ladder">×</button>
      </div>
      <div class="ladder-meta">${escapeHtml(meta || feed.feed_id || "")}</div>
      ${renderOrderTotals(orderLevels, fairValue)}
    </div>
    ${unseeded ? `<div class="unseeded-note">not seeded &middot; waiting for a snapshot</div>` : ""}
    ${innerBody}
  </section>`;
}

function renderLadderFairValue(instrument) {
  const canonical = canonicalInstrument(instrument);
  const matching = Array.from(strategies.values()).filter(strategy =>
    strategyTelemetryStatus(strategy).label !== "Offline" && strategyInstruments(strategy).includes(canonical));
  if (matching.length !== 1) return "";
  const actorsByLabel = new Map();
  for (const actor of matching[0].actors || []) {
    if (canonicalInstrument(actor.instrument) !== canonical) continue;
    const value = finiteOrNull(actor.fair_value_number);
    const label = actor.fair_value_is_valid && value !== null ? formatPrice(value) : "invalid";
    const actors = actorsByLabel.get(label) || [];
    actors.push(actor.actor_id);
    actorsByLabel.set(label, actors);
  }
  return Array.from(actorsByLabel, ([label, actors]) =>
    `<span class="ladder-fair-value" title="${escapeHtml(actors.join(", "))} fair value">${escapeHtml(label)}</span>`
  ).join("");
}

function renderOrderTotals(orderLevels, fairValue = "") {
  const totals = { buy: { count: 0, quantity: 0 }, sell: { count: 0, quantity: 0 } };
  for (const [key, level] of orderLevels) {
    const total = totals[key.split("|")[0]];
    if (!total) continue;
    total.count += level.count;
    total.quantity += level.quantity;
  }
  return `<div class="ladder-order-totals" title="Open strategy orders across all price levels; quantities are remaining base-asset amounts. Includes submitted orders and pending cancels.">
    <span class="bid-order-total" aria-label="Bids">${totals.buy.count} ord ${escapeHtml(formatQuantity(totals.buy.quantity))} qty</span>
    <span class="ask-order-total" aria-label="Offers">${totals.sell.count} ord ${escapeHtml(formatQuantity(totals.sell.quantity))} qty</span>
    ${fairValue}
  </div>`;
}

function renderBookRows(book, orderLevels, instrument = null, { contiguousTicks = false, rowPx = 24 } = {}) {
  const baseDepth = maxLevels || serverBookDepth;
  let depth = baseDepth;
  const asks = (book.asks || []).slice(0, depth).map(level => ({...level, cls: "ask-row"}));
  const bids = (book.bids || []).slice(0, depth).map(level => ({...level, cls: "bid-row"}));
  const tradeLevels = tradeLevelsForBook(book);
  const insideSpread = insideSpreadTest(asks, bids);
  const fills = Array.from(orderLevels.values()).filter(level => level.fills.length);
  const bestAsk = Number(book.asks?.[0]?.price);
  const bestBid = Number(book.bids?.[0]?.price);
  const tickSize = contiguousTicks && instrument
    ? marketChartHistory.byInstrument.get(canonicalInstrument(instrument))?.tickSize
    : null;

  let upper;
  let lower;
  let spreadTicks = [];
  let rangeNote = "";
  let omitSpreadRow = false;

  if (contiguousTicks && tickSize && Number.isFinite(bestAsk) && Number.isFinite(bestBid) && bestAsk > bestBid) {
    const tickKey = p => Math.round(Number(p) / tickSize);
    const askByTick = new Map((book.asks || []).map(l => [tickKey(l.price), l]));
    const bidByTick = new Map((book.bids || []).map(l => [tickKey(l.price), l]));
    const bestAskTick = tickKey(bestAsk);
    const bestBidTick = tickKey(bestBid);
    const gapTicks = bestAskTick - bestBidTick - 1;

    // Total vertical budget matches a normal dense ladder at `baseDepth`: (2 * baseDepth + 1) * 24px.
    const totalBudgetPx = (2 * baseDepth + 1) * 24;
    const totalRowBudget = Math.max(3, Math.floor(totalBudgetPx / Math.max(8, rowPx)));
    const maxSpreadRows = Math.max(0, Math.floor(totalRowBudget / 3));
    let centerRows = 1;
    if (gapTicks >= 0 && gapTicks <= maxSpreadRows) {
      omitSpreadRow = true;
      centerRows = gapTicks;
      for (let k = bestAskTick - 1; k > bestBidTick; k--) {
        const px = Number((k * tickSize).toPrecision(10));
        spreadTicks.push({ price: px, quantity: 0, cls: "emptied-row spread-tick-row" });
      }
    }
    depth = Math.max(1, Math.floor((totalRowBudget - centerRows) / 2));

    upper = [];
    for (let i = depth - 1; i >= 0; i--) {
      const k = bestAskTick + i;
      const px = Number((k * tickSize).toPrecision(10));
      const found = askByTick.get(k);
      upper.push(found ? { ...found, cls: "ask-row" } : { price: px, quantity: 0, cls: "emptied-row" });
    }
    lower = [];
    for (let i = 0; i < depth; i++) {
      const k = bestBidTick - i;
      const px = Number((k * tickSize).toPrecision(10));
      const found = bidByTick.get(k);
      lower.push(found ? { ...found, cls: "bid-row" } : { price: px, quantity: 0, cls: "emptied-row" });
    }
  } else {
    const normalRows = ladderRows(asks, bids, depth, [
      ...fills.map(level => level.price),
      ...Array.from(tradeLevels.values(), level => level.price),
    ].filter(price => !insideSpread(Number(price))));
    const traded = new Set(Array.from(tradeLevels.values(), level => Number(level.price)));
    const layout = instrument
      ? ladderMotion.layout(instrument, book, normalRows, depth, performance.now(), traded)
      : normalRows;
    upper = layout.upper;
    lower = layout.lower;
    rangeNote = layout.outsideAsk != null
      ? ` · ask ${formatPrice(layout.outsideAsk)} ↑`
      : layout.outsideBid != null ? ` · bid ${formatPrice(layout.outsideBid)} ↓` : "";
  }

  const shownPrices = new Set([...upper, ...spreadTicks, ...lower].map(level => formatPrice(level.price)));
  const spreadTrades = spreadTradesForBook(book);
  const spreadFills = fills.filter(level => insideSpread(Number(level.price)) && !shownPrices.has(formatPrice(level.price)));
  const levels = [...upper, ...spreadTicks, ...lower];
  const hasOrders = orderLevels.size > 0;
  const qtyFractionDigits = maxFractionDigits(levels, level => formatQuantity(level.quantity));
  const priceFractionDigits = maxFractionDigits(levels, level => formatPrice(level.price));
  const priceCharacters = Math.max(1, ...levels.map(level => formatPrice(level.price).split(".")[0].length))
    + (priceFractionDigits ? priceFractionDigits + 1 : 0);
  const orderFractionDigits = maxFractionDigits(orderLevelQuantities(orderLevels), value => formatQuantity(value));
  const maxQty = Math.max(1, ...levels.map(l => l.quantity || 0));
  const row = level => {
    const isEmpty = level.cls.startsWith("emptied-row");
    const priceSide = !isEmpty ? ""
      : Number(level.price) > bestAsk ? "ghost-ask"
      : Number(level.price) < bestBid ? "ghost-bid" : "";
    return renderLevel({...level, priceSide}, maxQty, qtyFractionDigits, priceFractionDigits,
      orderFractionDigits, orderLevels, hasOrders, tradeLevels);
  };
  // Share one center row so trades in the spread do not increase ladder height.
  // Span the mid label across unused trailing columns so the mid price is not
  // clipped to the price/qty columns when there are no spread trades or fills.
  const hasSpreadFills = hasOrders && spreadFills.length > 0;
  const totalCols = hasOrders ? 5 : 4;
  const midLabelColspan = spreadTrades ? 2 : hasSpreadFills ? 3 : totalCols;
  const spreadRow = omitSpreadRow
    ? spreadTicks.map(row).join("")
    : `<tr class="spread-row mid-row" title="Trades and fills inside the spread">
    <td colspan="${midLabelColspan}" class="mid-label" title="${escapeHtml(midLabel(book) + rangeNote)}"><span class="mid-label-text">${midLabel(book)}${escapeHtml(rangeNote)}</span></td>
    ${spreadTrades ? `<td class="trades">${renderTradeLevel(spreadTrades)}</td>` : ""}
    ${hasOrders && (spreadTrades || hasSpreadFills) ? `<td class="orders">${spreadFills.map(level => renderOrderLevel(level, orderFractionDigits)).join("")}</td>` : ""}
    ${spreadTrades || hasSpreadFills ? `<td class="depth"></td>` : ""}
  </tr>`;
  const spacerRow = `<tr class="spacer-row" aria-hidden="true"><td colspan="${totalCols}">&nbsp;</td></tr>`;
  const upperSpacers = spacerRow.repeat(Math.max(0, depth - upper.length));
  const lowerSpacers = spacerRow.repeat(Math.max(0, depth - lower.length));
  return `<div class="book-scroll"><table class="book-table${hasOrders ? " has-orders" : ""}" style="--price-stack-width:${priceCharacters}ch">
    <thead><tr><th class="price">Price</th><th class="qty">Qty</th><th class="trades" title="Market trades at each price in the last ${TRADE_FADE_MS / 1000} seconds, buys in blue and sells in orange; each trade adds to its side's total and restarts its fade, and a trade on the other side replaces it. Trades inside the spread share the midpoint row.">Trades</th>${hasOrders ? `<th class="orders">Orders</th>` : ""}<th class="depth">Depth</th></tr></thead>
    <tbody>
      ${upperSpacers}${upper.map(row).join("")}
      ${spreadRow}
      ${lower.map(row).join("")}${lowerSpacers}
    </tbody>
  </table></div>`;
}

/// Whether a price is strictly between the best bid and ask, where the
/// server totals trades on one row. Needs both sides.
function insideSpreadTest(asks, bids) {
  if (!asks.length || !bids.length) return () => false;
  const bestAsk = Math.min(...asks.map(level => Number(level.price)));
  const bestBid = Math.max(...bids.map(level => Number(level.price)));
  return price => price > bestBid && price < bestAsk;
}

/// The shown asks and bids, split at the mid row, plus an empty row for each
/// fading price (a trade or one of our full fills) whose level has left the
/// book, from among the shown levels; prices inside the spread go to the
/// spread row instead. An empty row is on neither side. A price past the
/// worst level shown gets no row, so its trade does not display. Empty rows
/// count toward the `depth` rows each half shows, so they push the worst
/// levels out rather than growing the ladder.
function ladderRows(asks, bids, depth, fadingPrices) {
  const shown = [...asks, ...bids];
  const prices = shown.map(level => Number(level.price));
  const low = Math.min(...prices);
  const high = Math.max(...prices);
  // With no asks, everything shown is a bid.
  const bestAsk = Math.min(...asks.map(level => Number(level.price)));
  const upper = [...asks];
  const lower = [...bids];
  const onLadder = new Set(shown.map(level => formatPrice(level.price)));
  for (const value of fadingPrices) {
    const price = Number(value);
    const key = formatPrice(price);
    if (onLadder.has(key) || !(price >= low && price <= high)) continue;
    onLadder.add(key);
    (price >= bestAsk ? upper : lower).push({price, quantity: 0, cls: "emptied-row"});
  }
  upper.sort((a, b) => b.price - a.price);
  lower.sort((a, b) => b.price - a.price);
  return {upper: upper.slice(-depth), lower: lower.slice(0, depth)};
}

function renderLevel(level, maxQty, qtyFractionDigits, priceFractionDigits, orderFractionDigits, orderLevels, hasOrders, tradeLevels) {
  const width = level.quantity > 0 ? Math.max(2, Math.min(100, (Number(level.quantity) / maxQty) * 100)) : 0;
  // Trades and orders show at their price whichever side holds it now.
  const orders = ["buy", "sell"].map(side => orderLevels.get(orderKey(side, level.price))).filter(Boolean);
  const trade = tradeLevels.get(formatPrice(level.price));
  return `<tr class="${level.cls}" data-price="${escapeHtml(String(level.price))}">
    <td class="price${level.priceSide ? ` ${level.priceSide}` : ""}"><span class="price-stack"><span class="price-stack-value">${renderAlignedNumber(formatPrice(level.price), priceFractionDigits)}</span></span></td>
    <td class="qty${level.stale ? " remembered-qty" : ""}"${level.stale ? ' title="Last known quantity; outside the current update range"' : ""}>${level.cls.startsWith("emptied-row") ? "" : renderAlignedNumber(formatQuantity(level.quantity), qtyFractionDigits)}</td>
    <td class="trades">${trade ? renderTradeLevel(trade) : ""}</td>
    ${hasOrders ? `<td class="orders">${orders.map(order => renderOrderLevel(order, orderFractionDigits)).join("")}</td>` : ""}
    <td class="depth"><span class="bar" style="width:${width}%"></span></td>
  </tr>`;
}

// Matches the server's TRADE_FADE: a level shows this long after its last
// trade, and its total starts again from zero after that.
const TRADE_FADE_MS = 3000;

/// The book's trades still fading, keyed by price, with the buys and sells at
/// each. A trade's side is its aggressor's. The server keeps the totals, so
/// every tab shows the same ones; the age is measured on the server's clock.
function tradeLevelsForBook(book) {
  const levels = new Map();
  const now = currentViewerUnixMs();
  for (const trade of book.trades || []) {
    const age = Math.max(0, now - Number(trade.last_trade_unix_ms));
    const quantity = Number(trade.quantity);
    const price = Number(trade.price);
    const side = String(trade.side || "").toLowerCase();
    if (!Number.isFinite(age) || age >= TRADE_FADE_MS || !Number.isFinite(quantity) || quantity <= 0) continue;
    if (!Number.isFinite(price) || (side !== "buy" && side !== "sell")) continue;
    const key = formatPrice(price);
    const current = levels.get(key);
    const count = Number(trade.count) || 0;
    if (!current || (current.side !== side && age < current.age)) {
      // The server keeps one side per price; should two arrive, the latest
      // wins, as it would there.
      levels.set(key, {price, side, quantity, count, age});
    } else if (current.side === side) {
      levels.set(key, {...current, quantity: current.quantity + quantity, count: current.count + count, age: Math.min(current.age, age)});
    }
  }
  return levels;
}

/// The server's total of the trades inside the spread, while it fades.
function spreadTradesForBook(book) {
  const trade = book.spread_trades;
  if (!trade) return null;
  const age = Math.max(0, currentViewerUnixMs() - Number(trade.last_trade_unix_ms));
  const quantity = Number(trade.quantity);
  const side = String(trade.side || "").toLowerCase();
  if (!Number.isFinite(age) || age >= TRADE_FADE_MS || !Number.isFinite(quantity) || quantity <= 0) return null;
  if (side !== "buy" && side !== "sell") return null;
  return {side, quantity, count: Number(trade.count) || 0, age};
}

function hasFadingTrades() {
  for (const book of books.values()) {
    if (tradeLevelsForBook(book).size > 0 || spreadTradesForBook(book)) return true;
  }
  return false;
}

function renderTradeLevel(trade) {
  // A negative delay starts the fade where it is, so re-rendering a snapshot
  // does not restart it. Totals sit flush right rather than aligned on the
  // decimal point: a few at a time, they read better without the gaps.
  const count = `${trade.count} ${trade.side}${trade.count === 1 ? "" : "s"}`;
  return `<span class="trade-qty trade-${trade.side}" style="animation-delay:-${Math.round(trade.age)}ms" title="${escapeHtml(count)}">${escapeHtml(formatQuantity(trade.quantity))}</span>`;
}

const ORDER_STATE_ORDER = ["submitted", "resting", "pending_cancel"];

function orderLevelsForInstrument(instrument) {
  const levels = new Map();
  for (const strategy of strategies.values()) {
    for (const order of strategy.active_orders || []) {
      if (canonicalInstrument(order.instrument) !== canonicalInstrument(instrument)) continue;
      const remaining = Number(order.remaining_quantity ?? order.quantity ?? 0);
      if (!Number.isFinite(remaining) || remaining <= 0) continue;
      const side = String(order.side || "").toLowerCase();
      const key = orderKey(side, order.price);
      const current = levels.get(key) || emptyOrderLevel();
      const state = orderDisplayState(order.status);
      current.quantity += remaining;
      current.count += 1;
      current.states[state].quantity += remaining;
      const filled = Number(order.filled_quantity ?? 0);
      if (Number.isFinite(filled) && filled > 0) current.states[state].filledQuantity += filled;
      current.states[state].count += 1;
      levels.set(key, current);
    }
    for (const order of strategy.recently_filled_orders || []) {
      if (canonicalInstrument(order.instrument) !== canonicalInstrument(instrument)) continue;
      const age = Math.max(0, (Number(strategy.timestamp_ns) - Number(order.updated_timestamp)) / 1e6
        + currentViewerUnixMs() - Number(strategy.received_unix_ms));
      const filled = Number(order.filled_quantity);
      if (!Number.isFinite(age) || age >= 3000 || !Number.isFinite(filled) || filled <= 0) continue;
      const side = String(order.side || "").toLowerCase();
      const key = orderKey(side, order.price);
      const current = levels.get(key) || emptyOrderLevel();
      current.side = side;
      current.price = order.price;
      current.fills.push({quantity: filled, age});
      levels.set(key, current);
    }
  }
  return levels;
}

function emptyOrderLevel() {
  return {
    fills: [],
    quantity: 0,
    count: 0,
    states: {
      submitted: { quantity: 0, filledQuantity: 0, count: 0 },
      resting: { quantity: 0, filledQuantity: 0, count: 0 },
      pending_cancel: { quantity: 0, filledQuantity: 0, count: 0 },
    },
  };
}

function orderDisplayState(status) {
  const normalized = String(status || "").toLowerCase();
  if (normalized === "pending_submit" || normalized === "submitted") return "submitted";
  // An order waiting for the fill its cancel was refused for is leaving the
  // book too.
  if (normalized === "pending_cancel" || normalized === "pending-cancel" || normalized === "pending_fill") {
    return "pending_cancel";
  }
  // Strategies built before the rename report "live"; it falls through here too.
  return "resting";
}

function orderLevelQuantities(orderLevels) {
  const quantities = [];
  for (const level of orderLevels.values()) {
    quantities.push(...level.fills.map(fill => fill.quantity));
    for (const state of ORDER_STATE_ORDER) {
      const quantity = level.states[state].quantity;
      if (quantity > 0) quantities.push(quantity);
      const filled = level.states[state].filledQuantity;
      if (filled > 0) quantities.push(filled);
    }
  }
  return quantities;
}

function renderOrderLevel(order, fractionDigits) {
  const entries = ORDER_STATE_ORDER
    .map(state => renderOrderState(state, order.states[state], fractionDigits))
    .filter(Boolean)
    .join("");
  const fills = order.fills.map(fill => `<span class="order-full-fill" style="animation-delay:-${fill.age}ms">${renderOrderState("filled", {quantity: 0, filledQuantity: fill.quantity}, fractionDigits)}</span>`).join("");
  return entries || fills ? `<span class="order-stack">${entries}${fills}</span>` : "";
}

function renderOrderState(state, bucket, fractionDigits) {
  if (!bucket || (bucket.quantity <= 0 && !(bucket.filledQuantity > 0))) return "";
  const quantity = renderAlignedNumber(formatQuantity(bucket.quantity), fractionDigits);
  const label = orderStateLabel(state);
  const filled = bucket.filledQuantity > 0
    ? `<span class="order-fill-separator" aria-hidden="true">/</span><span class="order-filled-qty" title="Filled quantity">${renderAlignedNumber(formatQuantity(bucket.filledQuantity), fractionDigits)}</span>`
    : "";
  const cancelMark = state === "pending_cancel"
    ? `<span class="order-cancel-box" aria-label="Pending cancel">C</span>`
    : "";
  return `<span class="order-entry order-${state.replace("_", "-")}" title="${escapeHtml(label)}">${cancelMark}<span class="order-qty" title="Remaining quantity">${quantity}</span>${filled}</span>`;
}

function orderStateLabel(state) {
  if (state === "filled") return "Fully filled";
  if (state === "submitted") return "Submitted, waiting for acknowledgement";
  if (state === "pending_cancel") return "Pending cancel acknowledgement";
  return "Submit acknowledged";
}

function orderKey(side, price) {
  return `${side}|${formatPrice(price)}`;
}

function midLabel(book) {
  const parts = [];
  if (book.mid != null) parts.push(`mid ${formatPrice(book.mid)}`);
  if (book.spread_bps != null) parts.push(`${formatNumber(book.spread_bps, 2)} bps`);
  return escapeHtml(parts.join(" · ") || "spread");
}

function formatPrice(value) {
  return formatNumber(value, priceDecimals(value));
}

function formatMaybePrice(value) {
  return value == null ? "" : formatPrice(value);
}

function formatQuantity(value) {
  return formatNumber(value, quantityDecimals(value));
}

function formatMaybeNumber(value) {
  if (value == null || !Number.isFinite(Number(value))) return "";
  return formatNumber(value, quantityDecimals(value));
}

function formatInteger(value) {
  if (value == null || !Number.isFinite(Number(value))) return "";
  return String(Math.trunc(Number(value)));
}

/// To the nearest integer, where `formatInteger` truncates.
function formatRounded(value) {
  if (value == null || !Number.isFinite(Number(value))) return "";
  return String(Math.round(Number(value)));
}

function formatDuration(ms) {
  const seconds = Math.max(0, Math.floor(Number(ms) / 1000));
  if (seconds <= 0) return "now";
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h`;
}

function formatNumber(value, decimals) {
  if (!Number.isFinite(Number(value))) return "";
  return Number(value).toFixed(decimals).replace(/[.]?0+$/, "");
}

function maxFractionDigits(values, formatter) {
  return values.reduce((max, value) => {
    const formatted = formatter(value);
    const decimalIndex = formatted.indexOf(".");
    return Math.max(max, decimalIndex === -1 ? 0 : formatted.length - decimalIndex - 1);
  }, 0);
}

function renderAlignedNumber(formatted, fractionDigits) {
  if (!formatted) return "";
  const [integer, fraction = ""] = formatted.split(".");
  if (fractionDigits <= 0) {
    return `<span class="number"><span class="number-int">${escapeHtml(integer)}</span></span>`;
  }
  const dotClass = fraction ? "number-dot" : "number-dot number-placeholder";
  return `<span class="number number-decimal" style="--fraction-ch:${fractionDigits}ch"><span class="number-int">${escapeHtml(integer)}</span><span class="${dotClass}">.</span><span class="number-frac">${escapeHtml(fraction)}</span></span>`;
}

function priceDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 2;
  if (abs >= 1) return 5;
  // At least five significant digits, so neighbouring ticks stay apart.
  return abs > 0 ? Math.min(20, Math.max(8, 4 - Math.floor(Math.log10(abs)))) : 8;
}

function quantityDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 1;
  if (abs >= 1) return 4;
  return 6;
}

function initialMaxLevels() {
  return parseMaxLevels(new URLSearchParams(window.location.search).get(URL_PARAM_LEVELS)) || DEFAULT_LEVELS;
}

function initialMarkets() {
  const params = new URLSearchParams(window.location.search);
  const rawMarkets = [
    params.get(URL_PARAM_MARKETS) || "",
    ...params.getAll("market"),
  ];
  return rawMarkets
    .flatMap(value => String(value).split(","))
    .map(canonicalInstrument)
    .filter(Boolean);
}

function parseMaxLevels(value) {
  const parsed = Number.parseInt(String(value ?? ""), 10);
  if (!Number.isFinite(parsed)) return null;
  return Math.max(MIN_LEVELS, Math.min(MAX_LEVELS, parsed));
}

function syncUrlParams() {
  syncLadderSubscriptions();
  const url = new URL(window.location.href);
  const levels = maxLevels || serverBookDepth;
  if (levels) {
    url.searchParams.set(URL_PARAM_LEVELS, String(levels));
  }
  url.searchParams.delete("tab");
  if (els.strategiesPanel.open) url.searchParams.delete(URL_PARAM_STRATEGIES);
  else url.searchParams.set(URL_PARAM_STRATEGIES, "collapsed");
  if (logStrategyId) {
    url.searchParams.set(URL_PARAM_LOG, strategyDisplayName(logStrategyId));
  } else {
    url.searchParams.delete(URL_PARAM_LOG);
  }
  if (chartStrategyId) {
    url.searchParams.set(URL_PARAM_CHART, strategyDisplayName(chartStrategyId));
  } else {
    url.searchParams.delete(URL_PARAM_CHART);
  }
  if (Object.hasOwn(STRATEGY_SORT_VALUES, strategySort.key)) {
    url.searchParams.set(URL_PARAM_SORT, `${strategySort.descending ? "-" : ""}${strategySort.key}`);
  } else {
    url.searchParams.delete(URL_PARAM_SORT);
  }
  const markets = Array.from(ladders);
  if (markets.length > 0) {
    url.searchParams.set(URL_PARAM_MARKETS, markets.join(","));
  } else {
    url.searchParams.delete(URL_PARAM_MARKETS);
  }
  if (marketView === "grid" || marketView === "both") url.searchParams.set(URL_PARAM_VIEW, marketView);
  else url.searchParams.delete(URL_PARAM_VIEW);
  const winKey = Object.entries(MARKET_WINDOWS).find(([, ms]) => ms === marketWindowMs)?.[0];
  if (winKey && winKey !== "5m") url.searchParams.set(URL_PARAM_WINDOW, winKey);
  else url.searchParams.delete(URL_PARAM_WINDOW);
  if (marketShowOrders) url.searchParams.delete(URL_PARAM_ORDERS);
  else url.searchParams.set(URL_PARAM_ORDERS, "0");
  const expList = Array.from(expandedLadders).filter(inst => ladders.has(inst));
  if (expList.length > 0) url.searchParams.set(URL_PARAM_EXPANDED, expList.join(","));
  else url.searchParams.delete(URL_PARAM_EXPANDED);
  url.searchParams.delete("market");
  if (url.href !== window.location.href) {
    window.history.replaceState(null, "", url);
  }
}

function urlHasParam(name) {
  return new URLSearchParams(window.location.search).has(name);
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, ch => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;",
  }[ch]));
}

let events;
let subscribedLadders;
function syncLadderSubscriptions() {
  const selection = Array.from(ladders).sort().join(",");
  if (selection === subscribedLadders) return;
  subscribedLadders = selection;
  if (events) events.close();
  for (const instrument of books.keys()) {
    if (!ladders.has(instrument)) books.delete(instrument);
  }
  const path = `/events?instruments=${encodeURIComponent(selection)}`;
  events = new EventSource(path);
  events.addEventListener("snapshot", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("books", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("status", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("strategies", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("strategy_log", event => applyStrategyLog(JSON.parse(event.data)));
  events.addEventListener("instruments", event => {
    addAvailableInstruments(JSON.parse(event.data).available_instruments);
    render();
  });
  events.addEventListener("open", () => {
    loadLogHistory(new Set(logLines));
    loadChartHistory();
  });

  events.onerror = () => {
    latestStatus = { connection: "disconnected", message: "event stream reconnecting" };
    renderStatus();
  };
}
syncLadderSubscriptions();
updatePanelVisibility();
render();
renderLog();
renderChartPanel();
