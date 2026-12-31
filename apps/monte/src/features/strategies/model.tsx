// The fleet table's columns. A few are always shown; the rest come in views,
// so each question (risk, execution, markouts) has its own layout.

import type { ReactNode } from "react";
import { Meter, Sparkline } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { feesPaid, netMarkouts, SEVERITY_RANK, DRAWDOWN_WARN_SHARE, strategyLists } from "../../lib/health.ts";
import { changeKey, dataLive, dataNow, midOffsets, now, severityOf, state, onlyPosition, tradedInstruments, ui, type StrategyView } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { pnlPoints, recentRun } from "../../lib/fleetHistory.ts";
import { parseMarket, quoteOf, venueName } from "../../lib/market.ts";

export interface MetricColumn {
  label: string;
  title?: string;
  header?: ReactNode;
  align?: "left" | "right";
  value: (s: Strategy) => number | string | null;
  render: (s: Strategy, mixedQuotes?: boolean) => ReactNode;
}

const HORIZONS = [0, 1, 2, 4, 8, 16];

function drawdownShare(s: Strategy): number | null {
  const drawdown = f.finite(s.drawdown);
  const shutdown = f.finite(s.drawdown_shutdown);
  if (drawdown == null || shutdown == null || shutdown <= 0) return null;
  return Math.max(0, drawdown) / shutdown;
}

/** Drawdown as a share of the shutdown limit, the reduce limit's mark on that scale, and how worrying it is. */
export function drawdownGauge(s: Strategy): { share: number; reduce: number | null; tone: "critical" | "warning" | ""; label: string } | null {
  const share = drawdownShare(s);
  if (share == null) return null;
  const reduce = Number(s.drawdown_reduce) > 0 ? Number(s.drawdown_reduce) / Number(s.drawdown_shutdown) : NaN;
  const tone = share >= DRAWDOWN_WARN_SHARE ? "critical" : Number.isFinite(reduce) && share >= reduce * DRAWDOWN_WARN_SHARE ? "warning" : "";
  return { share, reduce: Number.isFinite(reduce) ? reduce : null, tone, label: `Drawdown ${f.fixed(s.drawdown, 2)} of ${f.fixed(s.drawdown_shutdown, 0)} stop limit` };
}

/** For sorting: the offset furthest from the mid among the strategy's actors. */
function midOffsetBps(s: Strategy): number | null {
  const values = midOffsets(s.strategy_id).map(group => group.value);
  return values.length ? values.reduce((a, b) => (Math.abs(b) > Math.abs(a) ? b : a)) : null;
}

const numeric = (
  label: string,
  value: (s: Strategy) => number | null,
  text: (v: number, s: Strategy) => ReactNode,
  title?: string,
  toneOf?: (v: number) => string,
): MetricColumn => ({
  label,
  title,
  align: "right",
  value,
  render: s => {
    const v = value(s);
    return v == null ? <span className="subtle">—</span> : <span className={toneOf?.(v)}>{text(v, s)}</span>;
  },
});

const HOUR_MS = 3_600_000;

/**
 * A strategy's PnL over the last hour, from its run's history; until that is
 * read, from what the console sampled itself. It ends at the PnL shown now.
 */
function lastHour(s: Strategy): number[] {
  const history = state.history.get(s.strategy_id);
  const pnl = f.finite(s.pnl);
  if (!history) return (state.samples.get(s.strategy_id) ?? []).map(point => point.pnl);
  const line = recentRun(pnlPoints(history.points ?? []), now(), HOUR_MS).map(point => point.v);
  return pnl == null ? line : [...line, pnl];
}

const count = (v: number) => v.toLocaleString("en-US");

function pair(first: string, second: string, primary: keyof Strategy, secondary: keyof Strategy): MetricColumn {
  const text = (value: unknown) => {
    const n = f.finite(value);
    return n == null ? "—" : count(n);
  };
  return {
    label: `${first} / ${second}`,
    title: `${first} above ${second.toLowerCase()}. Sort by ${first.toLowerCase()}.`,
    header: <span className="metric-pair"><span>{first}</span><span>{second}</span></span>,
    align: "right",
    value: s => f.finite(s[primary]),
    render: s => (
      <span className="metric-pair">
        <span><span className="sr-only">{first} </span>{text(s[primary])}</span>
        <span className="muted"><span className="sr-only">{second} </span>{text(s[secondary])}</span>
      </span>
    ),
  };
}

export const COLUMNS: Record<string, MetricColumn> = {
  pnl: {
    label: "PnL", title: "Net of fees, in the strategy's quote currency", align: "right",
    value: s => f.finite(s.pnl),
    render: (s, mixedQuotes) => {
      const unit = mixedQuotes ? quoteOf(tradedInstruments(s)) : "";
      return <span className={`pnl-cell ${f.tone(s.pnl)}`}>{f.signed(s.pnl, 2)}{unit ? <span className="pnl-cell__unit"> {unit}</span> : null}</span>;
    },
  },
  activity: pair("Submits", "Cancels", "submit_actions_sent", "cancel_actions_sent"),
  rejections: pair("Rejects", "Cxl rejects", "rejects", "cancel_rejects"),
  position: {
    label: "Position",
    title: "Position in base units, one per instrument: positions are never added across instruments",
    align: "right",
    value: onlyPosition,
    render: s => {
      const positions = s.positions ?? [];
      if (positions.length === 0) return <span className="subtle">—</span>;
      if (positions.length === 1) return <>{f.compact(Number(positions[0].position))}</>;
      // One line per instrument, as the LiveViewer shows them.
      return (
        <span className="position-list">
          {positions.map(p => {
            const market = parseMarket(p.instrument);
            return <span key={p.instrument} data-tip={`${market.pair} · ${venueName(market.venue)}`}>{f.compact(Number(p.position))} <span className="subtle">{market.base}</span></span>;
          })}
        </span>
      );
    },
  },
  drawdown: {
    label: "Drawdown",
    title: "Drawdown against the stop limit; the mark is the reduce limit, and past it the track is hatched",
    // With no shutdown limit, any drawdown has nothing to stop it: it sorts as
    // the worst, not last. Only an unknown drawdown (mark invalid) is missing.
    value: s => {
      const share = drawdownShare(s);
      if (share != null) return share;
      const drawdown = f.finite(s.drawdown);
      return drawdown == null ? null : drawdown > 0 ? Infinity : 0;
    },
    render: s => {
      const gauge = drawdownGauge(s);
      if (!gauge) {
        // No drawdown (mark invalid), or no shutdown limit to measure it against.
        const drawdown = f.finite(s.drawdown);
        return drawdown == null ? <span className="subtle">—</span> : <span className="meter-cell__text">{f.fixed(drawdown, 1)}</span>;
      }
      return (
        <span className="meter-cell">
          <Meter value={gauge.share} mark={gauge.reduce} tone={gauge.tone} label={gauge.label} />
          <span className="meter-cell__text">{f.fixed(s.drawdown, 1)}</span>
        </span>
      );
    },
  },
  trend: {
    label: "Last hour",
    title: "PnL over the last hour, or since the run began if that is less. Sorts by how much it moved.",
    align: "right",
    value: s => {
      const line = lastHour(s);
      return line.length > 1 ? line[line.length - 1] - line[0] : null;
    },
    render: s => {
      const line = lastHour(s);
      const delta = line.length > 1 ? line[line.length - 1] - line[0] : null;
      // Grey: the PnL beside it has the colour, and it can have the other sign.
      return (
        <span className="trend-cell" data-tip={delta == null ? undefined : `${f.signed(delta, 2)} in the last hour`}>
          <Sparkline values={line} width={92} height={24} />
          {delta == null ? null : <span className="sr-only">{f.signed(delta, 2)} in the last hour</span>}
        </span>
      );
    },
  },
  fills: numeric("Fills", s => f.finite(s.fills), count),
  volume: {
    label: "Volume", title: "Quote amount filled this run", align: "right",
    value: s => f.finite(s.fill_volume_quote),
    render: (s, mixedQuotes) => {
      const v = f.finite(s.fill_volume_quote);
      if (v == null) return <span className="subtle">—</span>;
      return <>{mixedQuotes ? f.money(v, quoteOf(tradedInstruments(s))) : f.compact(v)}</>;
    },
  },
  fairValue: numeric("Fair value", s => f.finite(s.fair_value), (v, s) => (s.pnl_mark_valid === false ? <span className="warning-text">invalid</span> : f.price(v))),
  midOffset: {
    label: "Δ mid",
    title: "Each actor's fair value against its book's midpoint, in bps, averaged over about 10 s (positive: above the mid). Sorts by the one furthest from the mid.",
    align: "right",
    value: midOffsetBps,
    render: s => {
      const groups = midOffsets(s.strategy_id);
      if (!groups.length) return <span className="subtle">—</span>;
      return (
        <span className="mid-offsets">
          {groups.map(group => (
            <span key={`${group.instrument}|${group.value}`} data-tip={`${group.instrument}: ${group.actors.join(", ")}`}>
              {f.signed(group.value, 2)}
            </span>
          ))}
          {groups.length === 1 ? <span className="subtle"> bps</span> : null}
        </span>
      );
    },
  },
  hwm: numeric("High water", s => f.finite(s.high_water_mark), v => f.fixed(v, 2)),
  reduce: numeric("Reduce at", s => f.finite(s.drawdown_reduce), v => f.limit(v)),
  shutdown: numeric("Stop at", s => f.finite(s.drawdown_shutdown), v => f.limit(v)),
  orders: numeric("Open", s => (s.active_orders ?? []).length, count, "Open orders"),
  submits: numeric("Submits", s => f.finite(s.submit_actions_sent), count),
  cancels: numeric("Cancels", s => f.finite(s.cancel_actions_sent), count),
  fillRatio: numeric("Fill rate", s => (Number(s.submit_actions_sent) ? Number(s.fills) / Number(s.submit_actions_sent) : null), v => f.percent(v, 1), "Fills per submitted order"),
  rejects: numeric("Rejects", s => f.finite(s.rejects), count, "Orders the venue rejected"),
  cancelRejects: numeric("Cxl rejects", s => f.finite(s.cancel_rejects), count, "Cancels the venue refused, mostly orders that filled first"),
  errors: numeric("Unread errors", s => state.unreadErrors.get(s.strategy_id) ?? 0, v => (v ? <span className="warning-text">{v}</span> : <span className="subtle">—</span>), "Errors in the strategy log since you last read it"),
  gas: numeric("Gas", s => f.finite(s.gas_spent_mon), v => `${f.fixed(v, 3)} MON`, "MON paid for gas this run"),
  fees: numeric("Fees", feesPaid, v => f.fixed(v, 2), "Fees paid on fills"),
  ...Object.fromEntries(HORIZONS.map(h => [`mo${h}`, numeric(
    h === 0 ? "MO at fill" : `MO ${h}s`,
    s => netMarkouts(s).get(h) ?? null,
    v => f.signed(v, 2),
    `Markout ${h === 0 ? "at the fill" : `${h} s after each fill`}, net of fees, marked to the instrument's microprice excluding own orders`,
    v => f.tone(v),
  )])),
};

const FIXED_SORTS: Record<string, (s: Strategy) => number | string | null> = {
  severity: s => SEVERITY_RANK[severityOf(s.strategy_id)],
  name: s => f.strategyName(s.strategy_id),
  mode: s => s.mode ?? "",
};

function sortValue(s: Strategy, key: string) {
  return FIXED_SORTS[key] ? FIXED_SORTS[key](s) : COLUMNS[key]?.value(s) ?? null;
}

export const VIEW_LABEL: Record<StrategyView, { label: string; hint: string }> = {
  online: { label: "Online", hint: "Strategies reporting now, including stopped strategies" },
  running: { label: "Running", hint: "Online in Normal or Reduce mode, excluding pauses and off hours" },
  all: { label: "All", hint: "Every strategy seen, including those that went quiet" },
};

let membership: { key: string; lists: ReturnType<typeof strategyLists> } | undefined;

/** Counts, rows and keyboard navigation share one telemetry timestamp. */
export function strategiesIn(view: StrategyView): readonly Strategy[] {
  const key = changeKey("strategies", "status", "tick");
  if (membership?.key !== key) {
    membership = { key, lists: strategyLists(state.strategies.values(), dataLive() ? dataNow() : null) };
  }
  return membership.lists[view];
}

/** Whether a strategy trades one of the markets the table is narrowed to (any, with no filter). */
export function onChosenMarkets(s: Strategy, chosen: Set<string> | null = ui.instrumentFilter): boolean {
  return chosen == null || tradedInstruments(s).some(instrument => chosen.has(instrument));
}

function missing(value: number | string | null): boolean {
  return value == null || (typeof value === "number" && Number.isNaN(value));
}

const sortCache = new Map<string, { key: string; filter: Set<string> | null; list: Strategy[] }>();

/**
 * Strategies in table order: optionally only those of one severity, and only
 * those in one view (every one by default) on the markets chosen. Several
 * parts of a page ask for the same list on one render: it is worked out once
 * per change of the strategies, alerts, preferences or second, and must not
 * be changed by the caller.
 */
export function sortedStrategies(filter: string | null, view: StrategyView = "all", markets: Set<string> | null = null): readonly Strategy[] {
  const cacheKey = `${filter ?? ""}|${view}`;
  const { key: sortKey, dir } = state.prefs.sort;
  const key = changeKey("strategies", "alerts", "prefs", "tick", "status") + (sortKey === "midOffset" ? `:${changeKey("books")}` : "");
  const cached = sortCache.get(cacheKey);
  if (cached && cached.key === key && cached.filter === markets) return cached.list;
  const rows = strategiesIn(view)
    .filter(s => onChosenMarkets(s, markets) && (!filter || severityOf(s.strategy_id) === filter))
    // Each value is worked out once, not once per comparison.
    .map(s => ({ s, value: sortValue(s, sortKey), name: f.strategyName(s.strategy_id) }));
  rows.sort((a, b) => {
    const missingA = missing(a.value);
    const missingB = missing(b.value);
    if (missingA !== missingB) return missingA ? 1 : -1;
    const cmp = typeof a.value === "string" ? a.value.localeCompare(String(b.value)) : Number(a.value) - Number(b.value);
    return cmp ? cmp * dir : a.name.localeCompare(b.name);
  });
  const list = rows.map(row => row.s);
  sortCache.set(cacheKey, { key, filter: markets, list });
  return list;
}

/** The direction a column sorts in when first chosen: names A→Z, figures high→low. */
export function firstDirection(key: string): 1 | -1 {
  return key === "name" || key === "severity" || key === "mode" ? 1 : -1;
}
