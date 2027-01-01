// One simulated case, read as a strategy run is: its figures, then its PnL,
// its fills against the fair value, its order traffic and, when the same
// strategy ran live over those days, the two side by side. One time cursor
// is shared by every chart on a tab.

import { useEffect, useMemo, useState } from "react";
import {
  Button, Card, CardHeader, CompareTable, DataTable, EmptyState, IconButton, Legend, Notice, PageHeader, Segmented, Stat, StatGroup, Tabs, Tag, TimeChart,
  holdHeight, useAutoHeight, useToast, type Column, type Marker, type TabItem,
} from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { parseMarket, quoteOf, venueName } from "../../lib/market.ts";
import {
  COMPARE_LIMIT, caseAlerts, caseAmount, caseFigures, casePauses, dailyPnl, fillsBetween, isImported, pnlParts, positionPath, quoted, reasonLabel, setSimTab, tabsFor, useSimView, windowAround, type SimTab,
} from "../../lib/simulations.ts";
import { dayLabel, dayTimeLabel } from "../../lib/timeTicks.ts";
import type { SimulationCase, SimulationDetail, SimulationFill } from "../../lib/types.ts";
import { navigate, routeHref } from "../../app/router.ts";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { loadDetail, reloadList, useSimulation, useSimulationList } from "./data.ts";
import { toggleOrSay, windowLabel } from "./SimulationsPage.tsx";
import { ImportedResults, baseQuantity } from "./ImportedResults.tsx";
import { PhaseTag } from "./ResearchHistory.tsx";
import { useImportedRun } from "./library.ts";
import type { ImportedRun } from "./importResults.ts";
import { SimulationSkeleton } from "./SimulationsSkeleton.tsx";
import "../charts.css";
import "../strategy/strategy.css";
import "./simulations.css";

const MS_PER_NS = 1e-6;
const DRAWDOWN_PX = 72;
const TAB_LABEL: Record<SimTab, string> = { performance: "Performance", fills: "Fills", activity: "Activity", live: "Against live" };
const WINDOWS = [
  { value: 3_600_000, label: "1H" },
  { value: 6 * 3_600_000, label: "6H" },
  { value: 24 * 3_600_000, label: "1D" },
  { value: 0, label: "All" },
];
/** Past this many, the price chart shows them as a count rather than as marks. */
const MARKER_LIMIT = 400;

/** Amounts of a case, with the currency it quotes in: "+12.40 USDC". */
const moneyOf = (sim: SimulationDetail) => {
  const quote = quoteOf(sim.instruments ?? []);
  return (v: number | null) => quoted(v, quote);
};

function Figures({ sim }: { sim: SimulationCase & { fills?: SimulationFill[] } }) {
  const local = isImported(sim.id);
  const fig = caseFigures(sim);
  const pauses = casePauses(sim);
  const stats = Object.values(sim.summary.instr_stats ?? {});
  const submits = stats.reduce((sum, s) => sum + (Number(s.num_submit_attempts) || 0), 0);
  const rejects = stats.reduce((sum, s) => sum + (Number(s.num_submit_rejects) || 0), 0);
  const markouts = (sim.fills ?? []).map(fill => fill.markout_16s).filter((v): v is number => v != null && Number.isFinite(v));
  const meanMarkout = markouts.length ? markouts.reduce((a, b) => a + b, 0) / markouts.length : null;
  return (
    <Card className="sim__figures">
      <StatGroup label="Case figures" min={150}>
        <Stat
          label="PnL"
          info={local ? "PnL at the end of the simulation" : "Net of fees, marked to the fair value at the end of the run"}
          value={local ? caseAmount(fig.pnl, fig.quote, true) : f.signed(fig.pnl, 2)}
          unit={local || fig.pnl == null ? undefined : fig.quote}
          tone={f.tone(fig.pnl)}
          sub={fig.gas != null ? `${caseAmount(fig.net, fig.quote, local)} after ${local ? baseQuantity(fig.gas) : f.fixed(fig.gas, 2)} gas` : undefined}
        />
        {!local && <Stat label="Max drawdown" info="The deepest fall from the high water mark" value={f.fixed(fig.maxDrawdown, 2)} unit={fig.maxDrawdown == null ? undefined : fig.quote} sub={fig.pnl != null && fig.maxDrawdown ? `${f.fixed(fig.pnl / fig.maxDrawdown, 2)} PnL per drawdown` : undefined} />}
        <Stat label="Fills" value={fig.fills.toLocaleString("en-US")} sub={local ? undefined : `${f.money(fig.volume, fig.quote)} filled`} />
        <Stat label="Passive" info="Share of the volume that rested on the book rather than crossed the spread" value={f.percent(fig.passiveShare, 0)} sub={meanMarkout != null ? `Markout 16s ${f.signed(meanMarkout, 3)} a fill` : undefined} />
        <Stat label="Rejects" info="Share of submits the venue refused" value={f.percent(fig.rejectRate, 1)} tone={fig.rejectRate != null && fig.rejectRate > 0.01 ? "warning" : ""} sub={`${rejects.toLocaleString("en-US")} of ${submits.toLocaleString("en-US")} submits`} />
        {pauses && <Stat label="Paused" info={`Time without new orders. ${pauses.causes.join(". ")}.`} value={pauses.time} sub={pauses.share != null ? `${f.percent(pauses.share, 1)} of the run` : undefined} />}
        <Stat label="Max position" info="The furthest from flat the case went, either side" value={local ? baseQuantity(fig.maxExposure) : f.compact(fig.maxExposure)} sub={stats.length === 1 ? `Ended at ${local ? baseQuantity(stats[0].ending_position) : f.compact(stats[0].ending_position)}` : undefined} />
      </StatGroup>
    </Card>
  );
}

/**
 * Where the PnL came from, as a waterfall: each part starts where the one
 * before it ended, and the last bar is the net, from zero.
 */
function PnlBreakdown({ sim }: { sim: SimulationDetail }) {
  const money = moneyOf(sim);
  const parts = pnlParts(sim);
  if (!parts) {
    return (
      <Card>
        <CardHeader title="Where the PnL came from" />
        <EmptyState size="inline" title="Not taken apart">This run's simulator did not write the parts of its PnL.</EmptyState>
      </Card>
    );
  }
  let running = 0;
  const steps = parts.map(part => {
    const from = running;
    running += part.value;
    return { ...part, from, to: running };
  });
  const net = running;
  const ends = steps.flatMap(s => [s.from, s.to]);
  const low = Math.min(0, ...ends);
  const high = Math.max(0, ...ends);
  const span = high - low || 1;
  const at = (v: number) => `${((v - low) / span) * 100}%`;
  const bar = (from: number, to: number, tone: "pos" | "neg", total = false) => (
    <span className="sim-fall__track">
      <span className="sim-fall__zero" style={{ left: at(0) }} />
      <span
        className={`sim-fall__bar sim-fall__bar--${tone}${total ? " sim-fall__bar--total" : ""}`}
        style={{ left: at(Math.min(from, to)), width: `max(2px, ${(Math.abs(to - from) / span) * 100}%)` }}
      />
    </span>
  );
  return (
    <Card>
      <CardHeader title="Where the PnL came from" subtitle={sim.summary.gas_quote ? "Each part in turn, down to the PnL after gas" : "Each part in turn, down to the PnL"} />
      <ul className="sim-fall" aria-label="The PnL, part by part">
        {steps.map(step => (
          <li key={step.key} className="sim-fall__row" data-tip={step.note}>
            <span className="sim-fall__name">{step.label}</span>
            {bar(step.from, step.to, step.value >= 0 ? "pos" : "neg")}
            <span className="sim-fall__value">{money(step.value)}</span>
          </li>
        ))}
        <li className="sim-fall__row sim-fall__row--total">
          <span className="sim-fall__name">{sim.summary.gas_quote ? "After gas" : "PnL"}</span>
          {bar(0, net, net >= 0 ? "pos" : "neg", true)}
          <span className={`sim-fall__value ${net >= 0 ? "pos" : "neg"}`}>{money(net)}</span>
        </li>
      </ul>
    </Card>
  );
}

/** The PnL made on each day: one bad day and a steady loss read differently. */
function DailyPnl({ sim }: { sim: SimulationDetail }) {
  const money = moneyOf(sim);
  const days = useMemo(() => dailyPnl(sim.states), [sim]);
  const largest = Math.max(...days.map(d => Math.abs(d.pnl)), 1e-9);
  const best = days.reduce((a, b) => (b.pnl > a.pnl ? b : a), days[0]);
  const worst = days.reduce((a, b) => (b.pnl < a.pnl ? b : a), days[0]);
  return (
    <Card>
      <CardHeader
        title="By day"
        subtitle={days.length ? `Best ${dayLabel(best.day)} ${money(best.pnl)} · worst ${dayLabel(worst.day)} ${money(worst.pnl)}` : undefined}
      />
      {days.length ? (
        <ol className="sim-days" aria-label="PnL by day, in UTC">
          {days.map(d => (
            <li
              key={d.day}
              className={`sim-days__day${d.partial ? " sim-days__day--partial" : ""}`}
              tabIndex={0}
              data-tip={`${dayLabel(d.day)}${d.partial ? " (part of the day)" : ""} · ${money(d.pnl)}`}
            >
              <span className="sim-days__plot">
                {/* A flat day is neither: a grey mark on the line, not a sliver of gain. */}
                <span className={`sim-days__bar sim-days__bar--${d.pnl > 0 ? "pos" : d.pnl < 0 ? "neg" : "zero"}`} style={{ ["--share" as string]: Math.abs(d.pnl) / largest }} />
              </span>
              <span className="sim-days__label">{dayLabel(d.day)}</span>
              <span className="sr-only">{money(d.pnl)}</span>
            </li>
          ))}
        </ol>
      ) : <EmptyState size="inline" title="No states to count" />}
    </Card>
  );
}

function PerformanceTab({ sim }: { sim: SimulationDetail }) {
  const money = moneyOf(sim);
  const [hoverT, setHoverT] = useState<number | null>(null);
  const points = sim.states.map(s => ({ t: s.timestamp_ns * MS_PER_NS, pnl: s.pnl, drawdown: s.drawdown }));
  const pnl = points.map(p => ({ t: p.t, v: p.pnl }));
  const hwm = points.map(p => ({ t: p.t, v: p.pnl + Math.max(0, p.drawdown) }));
  const drawdown = points.map(p => ({ t: p.t, v: -Math.max(0, p.drawdown) }));
  const instrument = sim.instruments[0];
  const position = useMemo(() => (sim.instruments.length === 1 ? positionPath(sim.fills, instrument, sim.start_ns * MS_PER_NS) : []), [sim, instrument]);
  // A step line: the position holds until the next fill.
  const stepped = position.flatMap((p, i) => (i ? [{ t: p.t, v: position[i - 1].v }, p] : [p]));
  const end = sim.end_ns * MS_PER_NS;
  if (stepped.length) stepped.push({ t: end, v: stepped[stepped.length - 1].v });
  const shown = sim.states.length;
  const total = sim.states_total ?? shown;
  return (
    <div className="sim__stack">
      <Card flush>
        <CardHeader title="PnL" subtitle="Against its high water mark, with the drawdown beneath" />
        <div className="chart-pad">
          <div className="pnl-stack">
            <TimeChart
              label="PnL against its high water mark"
              height={260}
              format={money}
              formatTag={v => f.signed(v, 2)}
              baseline={0}
              hideTime
              hoverT={hoverT}
              onHover={setHoverT}
              series={[
                { key: "pnl", label: "PnL", color: "var(--color-pos)", points: pnl, signed: true, tag: true },
                { key: "hwm", label: "High water", color: "var(--color-text-subtle)", points: hwm, dashed: true },
              ]}
              empty="This case wrote no states"
            />
            <div className="pnl-stack__drawdown">
              <span className="pnl-stack__label">Drawdown</span>
              <TimeChart
                label="Drawdown from the high water mark"
                height={DRAWDOWN_PX}
                format={money}
                baseline={0}
                compact
                hoverT={hoverT}
                onHover={setHoverT}
                series={[{ key: "drawdown", label: "Drawdown", color: "var(--color-neg)", points: drawdown, area: true }]}
              />
            </div>
          </div>
          <Legend items={[
            { label: "PnL", color: "linear-gradient(90deg, var(--color-pos) 50%, var(--color-neg) 50%)", kind: "line" },
            { label: "High water", color: "var(--color-text-subtle)", kind: "dashed" },
            { label: "Drawdown", color: "var(--color-neg)", kind: "band" },
          ]} />
        </div>
      </Card>
      <div className="sim__pair">
        <PnlBreakdown sim={sim} />
        <DailyPnl sim={sim} />
      </div>
      {stepped.length > 1 ? (
        <Card flush>
          <CardHeader title="Position" subtitle={`${parseMarket(instrument).pair} · from flat, after each fill`} />
          <div className="chart-pad">
            <TimeChart
              label="Position over the run"
              height={140}
              format={v => f.compact(v)}
              baseline={0}
              compact
              hoverT={hoverT}
              onHover={setHoverT}
              series={[{ key: "position", label: "Position", color: "var(--chart-1)", points: stepped, area: true }]}
            />
          </div>
        </Card>
      ) : null}
      {total > shown ? (
        <p className="footnote">{shown.toLocaleString("en-US")} of {total.toLocaleString("en-US")} states drawn, evenly spaced: the figures above are the case's own, from all of them.</p>
      ) : null}
    </div>
  );
}

const fillKey = (fill: SimulationFill, index: number) => `${fill.timestamp_ns}|${index}`;

function FillsTab({ sim }: { sim: SimulationDetail }) {
  const start = sim.start_ns * MS_PER_NS;
  const end = sim.end_ns * MS_PER_NS;
  const instrument = sim.instruments[0];
  const [span, setSpan] = useState(WINDOWS[2].value);
  const [picked, setPicked] = useState<string | null>(null);
  const [center, setCenter] = useState(end);
  const [hover, setHover] = useState<number | null>(null);
  const { from, to } = windowAround(center, span, start, end);
  const states = sim.states.filter(s => {
    const t = s.timestamp_ns * MS_PER_NS;
    return t >= from && t <= to && s.fair_value != null;
  });
  const inWindow = fillsBetween(sim.fills, from, to);
  const decimals = f.priceDecimals(states[states.length - 1]?.fair_value);
  const pickedFill = picked ? sim.fills.find((fill, i) => fillKey(fill, i) === picked) : undefined;
  const markers: Marker[] = inWindow.length > MARKER_LIMIT ? [] : inWindow.map((fill, i) => ({
    key: `${fill.timestamp_ns}|${i}`,
    t: fill.timestamp_ns * MS_PER_NS,
    v: fill.price,
    dir: fill.side === "buy" ? "up" : "down",
    color: fill.side === "buy" ? "var(--color-bid)" : "var(--color-ask)",
    label: `${fill.side === "buy" ? "Buy" : "Sell"} ${f.quantity(fill.size)} @ ${f.price(fill.price, decimals)} · ${fill.passive ? "passive" : "crossed"}`,
  }));
  const rows = sim.fills.map((fill, index) => ({ fill, index }));
  const columns: Column<{ fill: SimulationFill; index: number }>[] = [
    { key: "time", header: "Time (UTC)", render: ({ fill }) => <span className="sim__time">{dayTimeLabel(fill.timestamp_ns * MS_PER_NS)}</span> },
    ...(sim.instruments.length > 1 ? [{ key: "market", header: "Instrument", render: ({ fill }: { fill: SimulationFill }) => parseMarket(fill.instrument).pair }] : []),
    { key: "side", header: "Side", render: ({ fill }) => <Tag dot={fill.side === "buy" ? "bid" : "ask"}>{fill.side === "buy" ? "Buy" : "Sell"}</Tag> },
    { key: "price", header: "Price", align: "right", render: ({ fill }) => f.price(fill.price, decimals) },
    { key: "size", header: "Size", align: "right", render: ({ fill }) => f.quantity(fill.size) },
    { key: "how", header: "How", title: "Rested on the book, or crossed the spread", render: ({ fill }) => (fill.passive ? "Passive" : <span className="warning-text">Crossed</span>) },
    { key: "fee", header: "Fee", align: "right", render: ({ fill }) => f.fixed(fill.fee, 3) },
    { key: "markout", header: "Markout 16s", align: "right", title: "Net of the fee, marked to the fair value 16 seconds later", render: ({ fill }) => <span className={f.tone(fill.markout_16s)}>{f.signed(fill.markout_16s, 3)}</span> },
  ];
  const pick = (row: { fill: SimulationFill; index: number }) => {
    setPicked(fillKey(row.fill, row.index));
    setCenter(row.fill.timestamp_ns * MS_PER_NS);
    // A whole run is too wide to find one fill in: open a day around it.
    if (span === 0) setSpan(WINDOWS[2].value);
  };
  const market = parseMarket(instrument);
  return (
    <div className="sim__stack">
      <Card flush>
        <CardHeader
          title="Fills against the fair value"
          subtitle={`${market.pair} · ${venueName(market.venue)} · ${dayTimeLabel(from)} → ${dayTimeLabel(to)} · ${inWindow.length.toLocaleString("en-US")} ${f.plural(inWindow.length, "fill")}`}
          actions={<Segmented label="Window" value={span} onChange={value => { setSpan(value); if (!picked) setCenter(end); }} options={WINDOWS} />}
        />
        <div className="market-chart">
          <TimeChart
            label={`${instrument} fair value with the simulated fills`}
            height={240}
            format={v => f.price(v, decimals)}
            series={[{ key: "fv", label: "Fair value", color: "var(--chart-neutral)", points: states.map(s => ({ t: s.timestamp_ns * MS_PER_NS, v: s.fair_value as number })) }]}
            markers={markers}
            hoverT={hover ?? (pickedFill ? pickedFill.timestamp_ns * MS_PER_NS : null)}
            onHover={setHover}
            empty="No fair value in this window"
          />
          <Legend items={[
            { label: "Fair value", color: "var(--chart-neutral)" },
            { label: "Buys ▲", color: "var(--color-bid)", kind: "box" },
            { label: "Sells ▼", color: "var(--color-ask)", kind: "box" },
          ]} />
          {inWindow.length > MARKER_LIMIT ? <p className="footnote">{inWindow.length.toLocaleString("en-US")} fills in this window: too many to mark one by one. Pick a shorter window, or a fill below.</p> : null}
        </div>
      </Card>
      <Card flush>
        <CardHeader title="Every fill" subtitle="Pick one to centre the chart on it" />
        <DataTable
          label="Simulated fills"
          columns={columns}
          rows={rows}
          rowKey={row => fillKey(row.fill, row.index)}
          selectedKey={picked}
          onRowClick={pick}
          dense
          height={420}
          empty={<EmptyState size="sm" icon="orders" title="This case did not fill" />}
        />
      </Card>
    </div>
  );
}

function ActivityTab({ sim }: { sim: SimulationDetail }) {
  const [hoverT, setHoverT] = useState<number | null>(null);
  const at = (h: { timestamp_ns: number }) => h.timestamp_ns * MS_PER_NS;
  const traffic = [
    { key: "submits", label: "Submits", color: "var(--chart-1)", points: sim.activity.map(h => ({ t: at(h), v: h.submits })) },
    { key: "cancels", label: "Cancels", color: "var(--chart-2)", points: sim.activity.map(h => ({ t: at(h), v: h.cancels })) },
  ];
  const total = sim.reject_reasons.reduce((sum, r) => sum + r.count, 0);
  const reasonColumns: Column<{ reason: string; count: number }>[] = [
    { key: "reason", header: "Reason", render: r => <span data-tip={r.reason}>{reasonLabel(r.reason)}</span> },
    { key: "count", header: "Rejects", align: "right", render: r => r.count.toLocaleString("en-US") },
    {
      key: "share",
      header: "Share",
      align: "right",
      render: r => (
        <span className="sim__share">
          <span className="sim__share-bar" style={{ width: `${total ? (r.count / total) * 100 : 0}%` }} aria-hidden="true" />
          {f.percent(total ? r.count / total : null, 0)}
        </span>
      ),
    },
  ];
  return (
    <div className="sim__activity">
      <Card flush>
        <CardHeader title="Order traffic" subtitle="Per hour" />
        <div className="chart-pad">
          <TimeChart label="Submits and cancels per hour" height={200} format={v => f.compact(v)} hideTime series={traffic} hoverT={hoverT} onHover={setHoverT} />
          <div className="pnl-stack__drawdown">
            <span className="pnl-stack__label">Rejects</span>
            <TimeChart
              label="Rejects per hour"
              height={DRAWDOWN_PX}
              format={v => f.compact(v)}
              baseline={0}
              compact
              hoverT={hoverT}
              onHover={setHoverT}
              series={[{ key: "rejects", label: "Rejects", color: "var(--chart-3)", points: sim.activity.map(h => ({ t: at(h), v: h.rejects })), area: true }]}
            />
          </div>
          <Legend items={[...traffic.map(s => ({ label: s.label, color: s.color })), { label: "Rejects", color: "var(--chart-3)", kind: "band" as const }]} />
        </div>
      </Card>
      <Card flush>
        <CardHeader title="Why the venue refused" subtitle={`${total.toLocaleString("en-US")} ${f.plural(total, "reject")}`} />
        <DataTable
          label="Rejects by reason"
          columns={reasonColumns}
          rows={sim.reject_reasons}
          rowKey={r => r.reason}
          dense
          empty={<EmptyState size="sm" icon="check" tone="ok" title="Nothing was refused" />}
        />
      </Card>
    </div>
  );
}

function LiveTab({ sim }: { sim: SimulationDetail }) {
  const money = moneyOf(sim);
  const live = sim.live;
  if (!live) return <EmptyState icon="strategy" title="No live run covers these days" />;
  const simPoints = sim.states.map(s => ({ t: s.timestamp_ns * MS_PER_NS, v: s.pnl }));
  const livePoints = live.points.map(p => ({ t: p.timestamp_ns * MS_PER_NS, v: p.pnl }));
  const simEnd = simPoints[simPoints.length - 1]?.v ?? null;
  const liveEnd = livePoints[livePoints.length - 1]?.v ?? null;
  const fills = caseFigures(sim).fills;
  const endGap = simEnd != null && liveEnd != null ? liveEnd - simEnd : null;
  // How far apart the two ran: the largest gap at any shared moment.
  // Both are in time order: one pass, each live point against the next simulated one.
  let widest = 0;
  let j = 0;
  for (const p of livePoints) {
    while (j < simPoints.length - 1 && simPoints[j].t < p.t) j += 1;
    if (simPoints[j]) widest = Math.max(widest, Math.abs(simPoints[j].v - p.v));
  }
  return (
    <div className="sim__live">
      <Card flush>
        <CardHeader
          title="Simulation against live"
          subtitle={<>Same strategy, same days · <a href={routeHref({ page: "strategy", id: live.strategy_id })}>{f.strategyName(live.strategy_id)}</a></>}
        />
        <div className="chart-pad">
          <TimeChart
            label="Simulated and live PnL over the same days"
            height={280}
            format={money}
            baseline={0}
            series={[
              { key: "live", label: "Live", color: "var(--chart-1)", points: livePoints, tag: true },
              { key: "sim", label: "Simulation", color: "var(--chart-2)", points: simPoints, dashed: true },
            ]}
          />
          <Legend items={[{ label: "Live", color: "var(--chart-1)" }, { label: "Simulation", color: "var(--chart-2)", kind: "dashed" }]} />
        </div>
      </Card>
      <Card flush>
        <CardHeader title="How close it ran" subtitle="A simulation that drifts from live is telling a story the venue did not" />
        <div className="chart-pad">
          <CompareTable
            before="Simulation"
            after="Live"
            rows={[
              { label: "PnL at the end", before: <span className={f.tone(simEnd)}>{money(simEnd)}</span>, after: <span className={f.tone(liveEnd)}>{money(liveEnd)}</span> },
              { label: "Fills", before: fills.toLocaleString("en-US"), after: live.fills != null ? live.fills.toLocaleString("en-US") : "—" },
            ]}
          />
          <dl className="sim__gap">
            <div><dt>Live − simulated, at the end</dt><dd className={f.tone(endGap)}>{money(endGap)}</dd></div>
            <div><dt>Widest gap</dt><dd>{f.fixed(widest, 2)}</dd></div>
            <div><dt>Live as a share of simulated PnL</dt><dd>{simEnd && liveEnd != null && simEnd > 0 ? f.percent(liveEnd / simEnd, 0) : "—"}</dd></div>
          </dl>
        </div>
      </Card>
    </div>
  );
}

const back = <Button variant="ghost" icon="chevronLeft" onClick={() => navigate({ page: "simulations" })}>All simulations</Button>;

function CaseHeader({ sim, run }: { sim: SimulationCase; run?: ImportedRun }) {
  const { compare } = useSimView();
  const toast = useToast();
  const compared = compare.includes(sim.id);
  const alerts = caseAlerts(sim);
  // Full, the button stays focusable (aria-disabled): its tip is reachable, and a press says why.
  const full = !compared && isImported(compare[0]) === Boolean(run) && compare.length >= COMPARE_LIMIT;
  return (
    <>
      <PageHeader
        compact
        title={<>{sim.name}<Tag outline className="sim__badge">{run ? "Imported · Not live" : "Simulation"}</Tag></>}
        subtitle={
          <>
            {run && <PhaseTag phase={run.study?.phase} />}
            {run && <code className="sims__spec" title="Import ID">{run.id.slice(-6)}</code>}
            {run?.title !== sim.name && <a href={routeHref({ page: "simulations" })}>{run?.title ?? sim.run_id}</a>}
            <span>{windowLabel(sim.start_ns, sim.end_ns, run ? sim.replay : undefined)}</span>
            {sim.instruments.map(instrument => <MarketName key={instrument} instrument={instrument} size="sm" />)}
            {sim.strategy ? <span>Simulates {sim.strategy}</span> : null}
          </>
        }
        actions={
          <>
            {back}
            <IconButton
              icon={compared ? "check" : "plus"}
              label={compared ? "Remove from the comparison" : full ? `Up to ${COMPARE_LIMIT} at once: remove one to add this` : "Add to the comparison"}
              aria-pressed={compared}
              aria-disabled={full || undefined}
              onClick={() => toggleOrSay(sim.id, toast)}
            />
          </>
        }
      />
      {alerts.length > 0 && <Notice tone="warning">
        {alerts.map(alert => <p key={alert.key} className="sim__alert">{alert.text}</p>)}
      </Notice>}
      <Figures sim={sim} />
    </>
  );
}

export function SimulationPage({ id }: { id: string }) {
  return isImported(id) ? <LocalPage id={id} /> : <BackendPage id={id} />;
}

function LocalPage({ id }: { id: string }) {
  const entry = useImportedRun(id);
  const run = entry?.run;
  const sim = run?.cases.find(item => item.id === id);
  return (
    <div className="page page--simulation">
      {run && sim?.replay ? <>
        <CaseHeader sim={sim} run={run} />
        <ImportedResults sim={sim} run={run} />
      </> : <EmptyState icon="flask" title={entry?.failed ? "Could not read local storage" : entry ? "This case is unavailable on this device" : "Reading imported results…"} action={back}>
        {entry && !entry.failed && "Import the original run folder from All simulations."}
      </EmptyState>}
    </div>
  );
}

function BackendPage({ id }: { id: string }) {
  const entry = useSimulation(id);
  const list = useSimulationList();
  const { tab } = useSimView();
  const panelBox = useAutoHeight();
  useEffect(() => {
    loadDetail(id);
    if (list.status !== "ready") void reloadList();
  }, [id]);

  if (entry.status === "loading") return <SimulationSkeleton id={id} />;
  if (entry.status !== "ready") {
    return (
      <div className="page">
        <PageHeader compact title={id.split("--").pop() ?? id} subtitle={<Tag outline>Simulation</Tag>} actions={back} />
        <EmptyState icon="alert" title="Could not read this case" action={<Button onClick={() => loadDetail(id, true)}>Try again</Button>}>{entry.status === "error" ? entry.message : "This backend serves no simulations."}</EmptyState>
      </div>
    );
  }
  const sim = entry.data;
  const tabs = tabsFor(sim);
  const current = tabs.includes(tab) ? tab : "performance";
  const items: TabItem<SimTab>[] = tabs.map(value => ({ value, label: TAB_LABEL[value] }));
  return (
    <div className="page page--simulation">
      <CaseHeader sim={sim} />
      <section className="strategy__sections" aria-label="Simulation sections">
        <div className="strategy__tabs-bar">
          <Tabs label="Simulation sections" items={items} value={current} onChange={value => { holdHeight(panelBox.current); setSimTab(value); }} />
        </div>
        <div className="strategy__tab" role="tabpanel" tabIndex={-1} aria-label={TAB_LABEL[current]} ref={panelBox}>
          <div key={current} className="motion-enter">
            {current === "performance" ? <PerformanceTab sim={sim} /> : null}
            {current === "fills" ? <FillsTab sim={sim} /> : null}
            {current === "activity" ? <ActivityTab sim={sim} /> : null}
            {current === "live" ? <LiveTab sim={sim} /> : null}
          </div>
        </div>
      </section>
    </div>
  );
}
