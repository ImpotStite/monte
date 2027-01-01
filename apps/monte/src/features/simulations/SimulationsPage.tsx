// Imported runs or simulations from the backend, a card per run and a row per case,
// judged by the same figures side by side: what it made, how far it fell,
// how much it traded and how. Picking cases (a row, or its box) compares
// them above the list; the arrow at a row's end opens it. Nothing here is
// live: the page says so, and nothing on it can act.

import { useEffect, useState, type CSSProperties } from "react";
import {
  Button, Card, Checkbox, CardHeader, DataTable, EmptyState, IconButton, Legend, Notice, PageHeader, Segmented, Select, Skeleton, Sparkline, Stack, Tag, TimeChart, cx,
  prefersReducedMotion, useToast, type Column, type Series, type ToastFn,
} from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import {
  COMPARE_LIMIT, caseAlerts, caseAmount, caseById, caseFigures, comparisonWarning, compareColor, compareDashed, isImported, quoted, setBaseline, setCompare, setCompareView, setHistory, setSimulationSource, sinceStart, toggleCompare, useSimView,
  type CaseFigures, type CompareView, type SimulationSource,
} from "../../lib/simulations.ts";
import { dayLabel } from "../../lib/timeTicks.ts";
import type { SimulationCase, SimulationDetail, SimulationRun } from "../../lib/types.ts";
import { ImportButton, RemoveRun, baseQuantity } from "./ImportedResults.tsx";
import { HistoryNav, PhaseTag } from "./ResearchHistory.tsx";
import { baselineOf, deltaText, PHASES, type Phase } from "./research.ts";
import { SimulationJobs } from "./SimulationJobs.tsx";
import { useLibrary } from "./library.ts";
import type { ImportedRun } from "./importResults.ts";
import { navigate, routeHref } from "../../app/router.ts";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { loadDetail, reloadList, useListReload, useSimulationList, useSimulations } from "./data.ts";
import { RunBones } from "./SimulationsSkeleton.tsx";
import "./simulations.css";

const MS_PER_NS = 1e-6;

/** "01 Dec → 08 Dec", or one day when the run fits in it. */
export function windowLabel(startNs: number, endNs: number, replay?: SimulationCase["replay"]): string {
  // The end is exclusive. Subtract one nanosecond before converting the day.
  const from = dayLabel(replay ? Number(BigInt(replay.start) / 1_000_000n) : startNs * MS_PER_NS);
  const to = dayLabel(replay ? Number((BigInt(replay.end) - 1n) / 1_000_000n) : endNs * MS_PER_NS - 1);
  return from === to ? from : `${from} → ${to}`;
}

/** "USDC", "USDC and ETH", "USDC, ETH and BTC". */
function listOf(words: string[]): string {
  return words.length < 2 ? words.join("") : `${words.slice(0, -1).join(", ")} and ${words[words.length - 1]}`;
}

/** The message when a fifth case is asked for: the four chosen stay. */
export const COMPARE_FULL = `Already comparing ${COMPARE_LIMIT}: remove one first`;

/** Ticks or unticks a case, saying so when a fifth is refused. */
export function toggleOrSay(id: string, toast: ToastFn) {
  if (!toggleCompare(id)) toast(COMPARE_FULL, "info");
}

/** A compared case's mark: its colour as a line, dashed for the fourth. */
function CaseSwatch({ id }: { id: string }) {
  return (
    <span
      className={cx("ds-swatch", compareDashed(id) ? "ds-swatch--dashed" : "ds-swatch--line", "sims__swatch")}
      style={{ "--swatch": compareColor(id) } as CSSProperties}
      aria-hidden="true"
    />
  );
}

/** Says in the list that a case's figures need a second look, and why. */
function AlertTag({ sim }: { sim: SimulationCase }) {
  const alerts = caseAlerts(sim);
  if (!alerts.length) return null;
  const why = alerts.map(alert => alert.text).join(" ");
  return <span className="sim__alerted" data-tip={why} tabIndex={0}>
    {alerts.some(alert => alert.early) ? "Stopped trading early" : "Has warnings"}<span className="sr-only">: {why}</span>
  </span>;
}

/** A case's row: its figures worked out once per render. */
interface Row { sim: SimulationCase; fig: CaseFigures }

function columns(run: SimulationRun, chosen: string[], toast: ToastFn): Column<Row>[] {
  const local = run.cases.some(sim => isImported(sim.id));
  const context = local && "title" in run ? ` in ${run.title} (${run.id.slice(-6)})` : "";
  const gas = run.cases.some(sim => sim.summary?.gas_quote != null);
  const full = chosen.length >= COMPARE_LIMIT;
  // One currency for the whole run is said once, in the header.
  const quotes = new Set(run.cases.map(sim => caseFigures(sim).quote));
  const unit = !local && quotes.size === 1 ? [...quotes][0] : "";
  const inUnit = (label: string) => unit ? <>{label} <span className="ds-table__unit">{unit}</span></> : label;
  const amount = (value: number | null, fig: CaseFigures) => unit ? f.signed(value, 2) : caseAmount(value, fig.quote, local);
  const fields: Column<Row>[] = [
    {
      key: "pick",
      header: <span className="sr-only">Compare</span>,
      // Room for the swatch, so picking a case moves nothing.
      width: 80,
      render: ({ sim }) => {
        const on = chosen.includes(sim.id);
        return (
          // The row ticks it too; the box is there for the keyboard and to show the state.
          // Full, it stays focusable (aria-disabled, not disabled): its tip is reachable, and a press says why.
          <span className="sims__pick" onClick={event => event.stopPropagation()}>
            <Checkbox
              checked={on}
              aria-disabled={!on && full ? true : undefined}
              aria-label={`Compare ${sim.name}${context}`}
              data-tip={!on && full ? `Up to ${COMPARE_LIMIT} at once` : undefined}
              onChange={() => toggleOrSay(sim.id, toast)}
            />
            {on ? <CaseSwatch id={sim.id} /> : null}
          </span>
        );
      },
    },
    {
      key: "case",
      header: "Case",
      width: 142,
      render: ({ sim }) => (
        <span className="sims__case">
          {/* The way in, as a link: the row itself picks the case for comparing. */}
          <a className="sims__name" href={routeHref({ page: "simulations", id: sim.id })} onClick={event => event.stopPropagation()}>{sim.name}</a>
          {sim.replay?.baseline && <span className="muted">Suggested baseline</span>}
          {sim.strategy ? <span className="muted">{sim.strategy}</span> : null}
          <AlertTag sim={sim} />
        </span>
      ),
    },
    {
      key: "market",
      header: "Instrument",
      width: 172,
      render: ({ sim }) => sim.instruments.length === 1
        ? <MarketName instrument={sim.instruments[0]} size="sm" />
        : <span className="muted">{sim.instruments.length} instruments</span>,
    },
    {
      key: "trend",
      header: "Over the run",
      width: 138,
      render: ({ sim, fig }) => <Sparkline values={sim.pnl_trend ?? []} width={112} height={24} baseline={0} tone={f.tone(fig.pnl)} />,
    },
    { key: "pnl", header: inUnit("PnL"), align: "right", title: local ? "PnL at the end of the simulation" : "Net of fees, marked to the fair value at the end", render: ({ fig }) => <span className={f.tone(fig.pnl)}>{amount(fig.pnl, fig)}</span> },
    ...(gas ? [{ key: "net", header: "After gas", align: "right" as const, title: "PnL less the gas the spec counted", render: ({ fig }: Row) => fig.gas == null ? "—" : <span className={f.tone(fig.net)}>{amount(fig.net, fig)}</span> }] : []),
    { key: "dd", header: "Max drawdown", align: "right", title: "The deepest fall from the high water mark", render: ({ fig }) => drawdownIn(fig.maxDrawdown, unit ? "" : fig.quote) },
    { key: "fills", header: "Fills", align: "right", render: ({ fig }) => fig.fills.toLocaleString("en-US") },
    { key: "volume", header: local ? "Volume (base)" : "Volume", align: "right",
      title: local ? "Base quantity filled for a single instrument" : "Quote amount filled",
      render: ({ fig }) => local ? baseQuantity(fig.volume) : f.money(fig.volume, unit ? "" : fig.quote) },
    { key: "passive", header: "Passive", align: "right", title: "Share of the volume that rested on the book", render: ({ fig }) => f.percent(fig.passiveShare, 0) },
    { key: "rejects", header: "Rejects", align: "right", title: "Share of submits the venue refused", render: ({ fig }) => f.percent(fig.rejectRate, 1) },
    { key: "exposure", header: "Max position", align: "right", title: "The furthest from flat, either side", render: ({ fig }) => local ? baseQuantity(fig.maxExposure) : f.compact(fig.maxExposure) },
    {
      key: "open",
      header: <span className="sr-only">Open</span>,
      width: 52,
      render: ({ sim }) => (
        // Pinned to the table's right edge, over the figures when the row scrolls.
        <span className="sims__open" onClick={event => event.stopPropagation()}>
          <IconButton morph variant="ghost" size="sm" icon="chevronRight" label={`Open ${sim.name}${context}`} onClick={() => navigate({ page: "simulations", id: sim.id })} />
        </span>
      ),
    },
  ];
  return local ? fields.filter(column => column.key !== "trend" && column.key !== "dd") : fields;
}

function RunCard({ run, chosen }: { run: SimulationRun | ImportedRun; chosen: string[] }) {
  const toast = useToast();
  const imported = run.cases.some(sim => isImported(sim.id)) && "specHash" in run ? run : undefined;
  if (imported && imported.cases.some(sim => !sim.replay)) {
    return <Card><CardHeader title={imported.title} subtitle="Reimport the original folder to validate these older results." actions={<RemoveRun run={imported} />} /></Card>;
  }
  const rows = run.cases.map(sim => ({ sim, fig: caseFigures(sim) }));
  const created = run.created_unix_ms ? f.age(Date.now() - run.created_unix_ms) : null;
  const picked = new Set(chosen);
  return (
    <Card flush aria-labelledby={`run-${run.id}`}>
      <CardHeader
        id={`run-${run.id}`}
        title={imported ? <span className="sims__title">{imported.title}</span> : run.id}
        actions={imported && <RemoveRun run={imported} />}
        subtitle={
          <span className="sims__meta">
            <span>{windowLabel(run.start_ns, run.end_ns, imported?.cases[0]?.replay)}</span>
            <span className="dot-sep" />
            <span>{run.cases.length} {f.plural(run.cases.length, "case")}</span>
            {imported && <code className="sims__spec" title="Import ID">{run.id.slice(-6)}</code>}
            {imported && <PhaseTag phase={imported.study?.phase} />}
            {imported && <span>{imported.study?.recordedAt != null ? "Recorded" : "Imported"} {new Date(imported.study?.recordedAt ?? imported.savedAt).toISOString().slice(0, 16).replace("T", " ")} UTC</span>}
            {run.spec ? <><span className="dot-sep" /><code className="sims__spec">{run.spec}</code></> : null}
            {created ? <><span className="dot-sep" /><span>Written {created}</span></> : null}
          </span>
        }
      />
      {imported?.notes.hypothesis && <p className="sims__hypothesis">{imported.notes.hypothesis}</p>}
      <DataTable
        label={`Cases of ${imported?.title ?? run.id}`}
        columns={columns(run, chosen, toast)}
        rows={rows}
        rowKey={row => row.sim.id}
        selectedKeys={picked}
        onRowClick={row => toggleOrSay(row.sim.id, toast)}
        className="sims__table"
      />
    </Card>
  );
}

/** A figure compared across cases; `better` says which way wins, 0 when neither does. */
interface Metric {
  label: string;
  info?: string;
  value: (fig: CaseFigures) => number | null;
  show: (v: number | null, fig: CaseFigures) => string;
  better: 1 | -1 | 0;
  toned?: boolean;
  /** An amount in the case's quote currency: not comparable across currencies. */
  money?: boolean;
  percentage?: boolean;
}

/** A drawdown is an amount too, unsigned: "12.40 USDC". */
function drawdownIn(value: number | null, quote: string): string {
  const text = f.fixed(value, 2);
  return value == null || !quote ? text : `${text} ${quote}`;
}

const metricsFor = (local: boolean): Metric[] => [
  { label: "PnL", value: fig => fig.pnl, show: (v, fig) => caseAmount(v, fig.quote, local), better: 1, toned: true, money: true },
  { label: "After gas", value: fig => (fig.gas == null ? null : fig.net), show: (v, fig) => caseAmount(v, fig.quote, local), better: 1, toned: true, money: true },
  { label: "Max drawdown", value: fig => fig.maxDrawdown, show: (v, fig) => drawdownIn(v, fig.quote), better: -1, money: true },
  { label: "PnL per drawdown", info: "PnL over the deepest fall: how much was made for the pain taken", value: fig => (fig.pnl != null && fig.maxDrawdown ? fig.pnl / fig.maxDrawdown : null), show: v => f.fixed(v, 2), better: 1, toned: true },
  { label: "Fills", value: fig => fig.fills, show: v => (v == null ? "—" : v.toLocaleString("en-US")), better: 0 },
  { label: local ? "Volume (base)" : "Volume", value: fig => fig.volume, show: local ? baseQuantity : (v, fig) => f.money(v, fig.quote), better: 0, money: !local },
  { label: "Passive", percentage: true, value: fig => fig.passiveShare, show: v => f.percent(v, 0), better: 0 },
  { label: "Rejects", percentage: true, value: fig => fig.rejectRate, show: v => f.percent(v, 1), better: -1 },
  { label: "Max position", value: fig => fig.maxExposure, show: local ? baseQuantity : v => f.compact(v), better: -1 },
];

/**
 * The winning value of a metric, when more than one case has it and one way
 * is better. A case that never filled wins nothing: its zero drawdown and
 * zero rejects are the absence of trading, not good trading. Amounts in
 * different currencies have no winner.
 */
function bestOf(metric: Metric, cases: CaseFigures[], mixed: boolean): number | null {
  if (!metric.better || (metric.money && mixed)) return null;
  const known = cases.filter(fig => fig.fills > 0 && metric.value(fig) != null);
  if (known.length < 2) return null;
  const values = known.map(fig => metric.value(fig)!);
  const best = metric.better > 0 ? Math.max(...values) : Math.min(...values);
  const winner = known[values.indexOf(best)];
  // Never pick a winner by digits that are hidden on screen.
  const label = metric.show(best, winner);
  return known.some((fig, i) => values[i] !== best && metric.show(values[i], fig) === label) ? null : best;
}

function MetricLabel({ metric }: { metric: Metric }) {
  return metric.info ? <span className="ds-term" data-tip={metric.info} tabIndex={0}>{metric.label}</span> : <>{metric.label}</>;
}

/** The figure itself: the best of a row in bold, not in a colour, since colour already names the case. */
function MetricValue({ metric, value, fig, best }: { metric: Metric; value: number | null; fig: CaseFigures; best: number | null }) {
  const text = metric.show(value, fig);
  const tone = metric.toned ? f.tone(value) : undefined;
  return best != null && value === best && fig.fills > 0
    ? <b className={tone} data-tip="Best of these">{text}<span className="sr-only"> (best)</span></b>
    : <span className={tone}>{text}</span>;
}

interface FiguresProps {
  cases: SimulationCase[];
  figures: Map<string, CaseFigures>;
  metrics: Metric[];
  /** The cases quote in more than one currency. */
  mixed: boolean;
  baseline?: CaseFigures;
  onFocus: (id: string | null) => void;
}

function Difference({ metric, fig, baseline }: { metric: Metric; fig: CaseFigures; baseline?: CaseFigures }) {
  if (!baseline || baseline === fig) return null;
  const unit = metric.percentage ? "pp" : metric.money ? fig.quote : "";
  const text = deltaText(metric.value(fig), metric.value(baseline), unit);
  if (!text) return <span className="sims__delta">Δ —</span>;
  return <span className="sims__delta"><span className="sr-only">Change from baseline </span>Δ {text}</span>;
}

function FiguresTable({ cases, figures, metrics, mixed, baseline, onFocus }: FiguresProps) {
  const tableColumns: Column<Metric>[] = [
    { key: "metric", header: <span className="sr-only">Figure</span>, render: metric => <MetricLabel metric={metric} /> },
    ...cases.map(sim => ({
      key: sim.id,
      header: (
        <span className="sims__compare-head" onPointerEnter={() => onFocus(sim.id)} onPointerLeave={() => onFocus(null)}>
          <CaseSwatch id={sim.id} />
          <span className="sims__label" title={sim.name}>{sim.name}</span>
          {baseline === figures.get(sim.id) && <Tag outline>Baseline</Tag>}
        </span>
      ),
      align: "right" as const,
      render: (metric: Metric) => {
        const fig = figures.get(sim.id)!;
        const best = bestOf(metric, cases.map(other => figures.get(other.id)!), mixed);
        return <>
          <MetricValue metric={metric} value={metric.value(fig)} fig={fig} best={best} />
          <Difference metric={metric} fig={fig} baseline={baseline} />
        </>;
      },
    })),
  ];
  return <DataTable label="Figures of the compared cases" columns={tableColumns} rows={metrics} rowKey={metric => metric.label} dense className="sims__figures-table" />;
}

/**
 * The same figures as bars, a tile per figure: sizes read at a glance. A
 * figure with values on both sides of zero is drawn from a centre line.
 * Amounts in different currencies get no bars: one scale would compare them.
 */
function FiguresBars({ cases, figures, metrics, mixed, baseline, onFocus }: FiguresProps) {
  return (
    <div className="sims__bars" role="list" aria-label="Figures of the compared cases">
      {metrics.map(metric => {
        const values = cases.map(sim => metric.value(figures.get(sim.id)!));
        const unscaled = Boolean(metric.money && mixed);
        const scale = Math.max(0, ...values.map(v => Math.abs(v ?? 0)));
        const signed = values.some(v => v != null && v < 0);
        const best = bestOf(metric, cases.map(sim => figures.get(sim.id)!), mixed);
        return (
          <section key={metric.label} className="sims__bar-tile" role="listitem" aria-label={metric.label}>
            <h3 className="sims__bar-title"><MetricLabel metric={metric} /></h3>
            {cases.map((sim, i) => {
              const value = values[i];
              const share = scale && value != null ? Math.abs(value) / scale : 0;
              const style = {
                "--bar": compareColor(sim.id),
                "--bar-share": share,
              } as CSSProperties;
              return (
                <div
                  key={sim.id}
                  className={cx("sims__bar", signed && "sims__bar--signed", value != null && value < 0 && "sims__bar--neg", !value && "sims__bar--none", compareDashed(sim.id) && "sims__bar--hatched")}
                  style={style}
                  onPointerEnter={() => onFocus(sim.id)}
                  onPointerLeave={() => onFocus(null)}
                >
                  <span className="sims__bar-name" title={sim.name}>{sim.name}</span>
                  {unscaled
                    ? <span className="sims__bar-track sims__bar-track--none" aria-hidden="true" />
                    : <span className="sims__bar-track" aria-hidden="true"><span className="sims__bar-fill" /></span>}
                  <span className="sims__bar-value">
                    <MetricValue metric={metric} value={value} fig={figures.get(sim.id)!} best={best} />
                    {baseline === figures.get(sim.id) ? <span className="sims__delta">Baseline</span>
                      : <Difference metric={metric} fig={figures.get(sim.id)!} baseline={baseline} />}
                  </span>
                </div>
              );
            })}
          </section>
        );
      })}
    </div>
  );
}

/**
 * PnL curves on one clock: each case's own when they share a window. When
 * they do not, each is laid from its own start and the time is time since
 * then: a shifted clock would print times at which nothing happened.
 */
function compareSeries(cases: SimulationCase[], details: Map<string, SimulationDetail>, failed: Set<string>) {
  const fromStart = new Set(cases.map(sim => sim.start_ns)).size > 1;
  const series: Series[] = cases.map(sim => {
    const shift = fromStart ? -sim.start_ns * MS_PER_NS : 0;
    return {
      key: sim.id,
      label: failed.has(sim.id) ? `${sim.name} · could not load` : sim.name,
      color: compareColor(sim.id),
      dashed: compareDashed(sim.id),
      points: (details.get(sim.id)?.states ?? []).map(s => ({ t: s.timestamp_ns * MS_PER_NS + shift, v: s.pnl })),
    };
  });
  return { series, fromStart };
}

const FIGURE_VIEWS: { value: CompareView; label: string }[] = [
  { value: "table", label: "Table" },
  { value: "bars", label: "Bars" },
];

function CompareCard({ ids, runs, figuresView }: { ids: string[]; runs: SimulationRun[]; figuresView: CompareView }) {
  const [focus, setFocus] = useState<string | null>(null);
  const selected = ids.map(id => caseById(runs, id)).filter((sim): sim is SimulationCase => sim != null);
  const local = isImported(ids[0]);
  // The same case name can appear in several imports of an experiment.
  const cases = selected.map(sim => local && selected.some(other => other !== sim && other.name === sim.name)
    ? { ...sim, name: `${sim.run_id.slice(-6)} · ${sim.name}` }
    : sim);
  const caseIds = local ? [] : cases.map(sim => sim.id);
  const loaded = useSimulations(caseIds);
  // Asked for once per case: a failure waits for its Retry, not for the next render.
  const idsKey = caseIds.join(",");
  useEffect(() => { for (const id of idsKey.split(",")) if (id) loadDetail(id); }, [idsKey]);
  const details = new Map<string, SimulationDetail>();
  const failed = new Set<string>();
  for (const [id, entry] of loaded) {
    if (entry.status === "ready") details.set(id, entry.data);
    else if (entry.status === "error") failed.add(id);
  }
  const figures = new Map(cases.map(sim => [sim.id, caseFigures(sim)]));
  const { series, fromStart } = compareSeries(cases, details, failed);
  const waiting = cases.some(sim => loaded.get(sim.id)?.status === "loading");
  const { baseline: choice } = useSimView();
  const mismatch = comparisonWarning(cases);
  const reference = mismatch ? undefined : baselineOf(cases, choice);
  const early = cases.filter(sim => caseAlerts(sim).some(alert => alert.early));
  const phases = new Set(cases.map(sim => sim.replay?.phase ?? "unspecified"));
  const phaseLabel = phases.size === 1 ? PHASES[[...phases][0] as Phase] : "Mixed phases";
  const metrics = metricsFor(local)
    .filter(metric => cases.some(sim => metric.value(figures.get(sim.id)!) != null))
    .map(metric => mismatch ? { ...metric, better: 0 as const } : metric);
  const Figures = figuresView === "bars" && !mismatch ? FiguresBars : FiguresTable;
  const quotes = Array.from(new Set(cases.map(sim => figures.get(sim.id)!.quote).filter(Boolean)));
  const mixed = quotes.length > 1;
  // One currency: the readout carries it. Several: each amount stays bare, and the notice says why.
  const format = (v: number) => quoted(v, mixed ? "" : quotes[0] ?? "");
  const failedCases = cases.filter(sim => failed.has(sim.id));
  const retry = () => { for (const sim of failedCases) loadDetail(sim.id, true); };

  return (
    <Card flush className="sims__compare" id="sims-compare" tabIndex={-1} aria-labelledby="sims-compare-title">
      <CardHeader
        id="sims-compare-title"
        title="Compare"
        subtitle={`${cases.length} cases${local ? ` · ${phaseLabel}` : fromStart ? " · each from its own start" : ""}`}
        actions={
          <>
            {reference && <Select align="start" label="Baseline" value={reference.id} onChange={setBaseline}
              options={cases.map(sim => ({ value: sim.id, label: <span className="sims__baseline-name" title={sim.name}>{sim.name}</span> }))} />}
            {!mismatch && <Segmented label="Figures as" value={figuresView} onChange={setCompareView} options={FIGURE_VIEWS} />}
          </>
        }
      />
      <div className="sims__compare-body">
        {mixed && !mismatch ? <Notice tone="warning">These cases quote in {listOf(quotes)}: amounts are not comparable.</Notice> : null}
        {mismatch && <Notice tone="warning">{mismatch} Rankings, deltas and bars are unavailable.</Notice>}
        {early.length > 0 && <Notice tone="warning">{listOf(early.map(sim => sim.name))} stopped trading before the end of the run. Open the case to see why.</Notice>}
        {local && phases.size > 1 && <div className="sims__meta">
          {cases.map(sim => <span className="sims__phase" key={sim.id}><CaseSwatch id={sim.id} />{sim.name}
            <PhaseTag phase={sim.replay?.phase as Phase} /></span>)}
        </div>}
        {!local && <div className="sims__compare-chart">
          <TimeChart
            label="PnL of the compared cases"
            height={240}
            format={format}
            formatTime={fromStart ? sinceStart : undefined}
            formatTipTime={fromStart ? t => `${sinceStart(t)} from the start` : undefined}
            baseline={0}
            series={series}
            emphasis={focus}
            empty={waiting ? "Loading the cases' PnL…"
              : failedCases.length === cases.length ? <span>Could not load these cases · <Button size="sm" variant="ghost" onClick={retry}>Retry</Button></span>
              : "No PnL in these cases"}
          />
          <Legend
            items={series.map(s => ({ key: s.key, label: s.label, color: s.color, kind: s.dashed ? "dashed" as const : "line" as const }))}
            active={focus}
            onHover={setFocus}
          />
          {failedCases.length && failedCases.length < cases.length ? (
            <p className="sims__failed">
              {listOf(failedCases.map(sim => sim.name))} could not load
              <span className="dot-sep" />
              <Button size="sm" variant="ghost" onClick={retry}>Retry</Button>
            </p>
          ) : null}
        </div>}
        {/* Keyed by view: the other layout fades in rather than snapping. */}
        <div key={figuresView} className="motion-enter">
          {reference && <p className="sims__explain" aria-live="polite">Δ vs {reference.name} · Rate differences in percentage points (pp)</p>}
          <Figures cases={cases} baseline={reference && figures.get(reference.id)} figures={figures} metrics={metrics} mixed={mixed} onFocus={setFocus} />
        </div>
      </div>
    </Card>
  );
}

/** The sticky header keeps comparison actions within reach as the list scrolls. */
function CompareActions({ chosen }: { chosen: string[] }) {
  const count = chosen.length;
  const show = () => {
    const card = document.getElementById("sims-compare");
    card?.scrollIntoView({ behavior: prefersReducedMotion() ? "auto" : "smooth", block: "start" });
    card?.focus({ preventScroll: true });
  };
  return (
    <div className="sims__selection">
      <span className="sims__swatches" aria-hidden="true">{chosen.map(id => <CaseSwatch key={id} id={id} />)}</span>
      <span role="status">{count === 1 ? "Pick one more to compare" : `${count} of ${COMPARE_LIMIT} selected`}</span>
      {count >= 2 && <Button size="sm" variant="secondary" onClick={show}>Show comparison</Button>}
      <Button size="sm" variant="ghost" aria-label="Clear comparison" onClick={() => setCompare([])}>Clear</Button>
    </div>
  );
}

export function SimulationsPage() {
  const [review, setReview] = useState<string[]>();
  const backend = useSimulationList();
  const [error, setError] = useState("");
  const reload = useListReload();
  const { source, compare, compareView, history } = useSimView();
  const library = useLibrary(compare, history);
  const local = source ? source === "local" : library.groups.length > 0;
  const index = local && history === null && library.groups.length > 0;
  const hasHistory = local && library.groups.length > 0;
  useEffect(() => {
    if (library.ready && !library.failed && history != null && !library.groups.some(group => group.key === history)) setHistory(null);
  }, [library.ready, library.failed, history, library.groups]);
  const list = local ? { status: "ready" as const, data: { runs: library.runs, root: undefined } } : backend;
  const switchTo = (value: SimulationSource) => {
    if (value !== (local ? "local" : "backend")) setSimulationSource(value);
    setError("");
  };
  useEffect(() => { if (library.ready && !local) void reloadList(); }, [local, library.ready]);
  const runs = list.status === "ready" ? list.data.runs : [];
  const visible = local ? runs.filter(run => library.visible.has(run.id)) : runs;
  const visibleCount = visible.reduce((n, run) => n + run.cases.length, 0);
  const cases = runs.flatMap(run => run.cases).filter(sim => !local || sim.replay);
  const chosen = compare.filter(id => cases.some(sim => sim.id === id));
  useEffect(() => {
    if (local && library.loadedComparison && compare.length > chosen.length) {
      setError("Some selected cases are unavailable on this device. Import the original folders to compare them.");
      setCompare(chosen);
    }
  }, [local, library.loadedComparison, compare, chosen]);
  // Wait for the library read before moving focus from Save & review.
  useEffect(() => {
    if (!review) return;
    if (compare.join() !== review.join() || library.failed) return setReview(undefined);
    if (!library.loadedComparison) return;
    document.getElementById("sims-compare")?.focus();
    setReview(undefined);
  }, [review, compare, library.failed, library.loadedComparison]);
  let body;
  if (!library.ready || list.status === "loading") {
    body = <Skeleton label="simulations"><Stack gap={4}><RunBones /></Stack></Skeleton>;
  } else if (list.status === "unsupported") {
    body = (
      <EmptyState icon="flask" title="This backend serves no simulations">
        Import a local run folder with <code>simulation.json</code> and <code>summary.json</code> to review it here.
      </EmptyState>
    );
  } else if (list.status === "error") {
    body = (
      <EmptyState icon="alert" title="Could not read the simulations" action={<Button busy={reload.busy} onClick={() => void reloadList()}>Try again</Button>}>
        {list.message}
      </EmptyState>
    );
  } else if (!runs.length && !hasHistory) {
    body = (
      <EmptyState icon="flask" title="No simulations yet">
        Choose a run folder with <code>simulation.json</code> and <code>summary.json</code>. Imported results stay on this device.
      </EmptyState>
    );
  } else {
    body = (
      <>
        {!local && reload.staleError ? (
          <Notice tone="warning" live>
            Could not reload: {reload.staleError}.{reload.loadedAt != null ? ` Showing the list from ${f.clock(reload.loadedAt, false)} UTC.` : " Showing the list read before."}
          </Notice>
        ) : null}
        {chosen.length >= 2 ? <CompareCard ids={chosen} runs={runs} figuresView={compareView} /> : null}
        {hasHistory && <HistoryNav groups={library.groups} history={history} />}
        {local && !index && library.loadingGroup && <span role="status">Reading runs…</span>}
        {!index && visible.map(run => <RunCard key={run.id} run={run} chosen={chosen} />)}
        {local && !index && visible.length < library.total &&
          <Button variant="ghost" onClick={library.showMore}>Show more runs ({library.total - visible.length} remaining)</Button>}
      </>
    );
  }

  return (
    <div className="page simulations-page">
      <PageHeader
        title="Simulations"
        subtitle={
          <>
            <Tag outline>Not live</Tag>
            {index ? <span>{library.groups.length} {library.groups.length === 1 ? "hypothesis" : "hypotheses"}</span> : list.status === "ready" && (!local || !library.loadingGroup) ? (
              <>
                <span>{local && !index && visible.length < library.total ? `${visible.length} of ${library.total}` : visible.length} {f.plural(visible.length, "run")}</span>
                <span className="dot-sep" />
                <span>{visibleCount} {f.plural(visibleCount, "case")}</span>
                {!index && cases.length >= 2 && <><span className="dot-sep" /><span>Select 2–{COMPARE_LIMIT} cases to compare</span></>}
                {list.data.root ? <><span className="dot-sep" /><code className="sims__spec">{list.data.root}</code></> : null}
              </>
            ) : null}
          </>
        }
        actions={<>
          {(library.groups.length > 0 || local) && <Segmented label="Simulation source" value={local ? "local" : "backend"}
            options={[{ value: "local", label: "Imported" }, { value: "backend", label: "Backend" }]} onChange={switchTo} />}
          {!local && list.status === "ready" && <Button variant="ghost" busy={reload.busy} onClick={() => void reloadList()}>Reload</Button>}
          <ImportButton onImported={() => { setHistory(); switchTo("local"); }} onError={setError} />
        </>}
      />
      <div className="sims">
        {error && <Notice live tone="warning">{error}</Notice>}
        {library.failed && <Notice tone="warning">Could not read the local library. Reload to try again.</Notice>}
        {library.temporary && <Notice tone="warning">Local storage is unavailable. Imports will last until you reload.</Notice>}
        <SimulationJobs onCompare={setReview} />
        {body}
        {chosen.length > 0 && <CompareActions chosen={chosen} />}
      </div>
    </div>
  );
}
