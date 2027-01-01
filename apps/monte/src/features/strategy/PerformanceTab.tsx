import { useState, type ReactNode } from "react";
import { Card, Notice, CardHeader, Legend, Segmented, TimeChart, type Series } from "../../ds/index.ts";
import { HorizonChart } from "./HorizonChart.tsx";
import { netMarkouts } from "../../lib/health.ts";
import * as f from "../../lib/format.ts";
import { setPref, state } from "../../lib/store.ts";
import { useSortable } from "../../app/sortable.tsx";

import { FillHeight } from "./FillHeight.tsx";
import { RANGES } from "./ranges.ts";
import { runPoints } from "./runHistory.ts";

const DEFAULT_HORIZONS = [0, 1, 2, 4, 8, 16];
const RAMP_STEPS = 6;

const PERFORMANCE_CARDS = ["markout", "horizon"];
const PERFORMANCE_LABEL: Record<string, string> = { markout: "Cumulative markout", horizon: "Markout by horizon" };

/**
 * Horizons are ordered, so they share one hue from faint (at the fill) to
 * strong (the longest), the same in every chart that shows them.
 */
function horizonColor(index: number, count: number) {
  const step = count <= 1 ? RAMP_STEPS : Math.round((index * (RAMP_STEPS - 1)) / (count - 1)) + 1;
  return `var(--horizon-${step})`;
}

const horizonLabel = (seconds: number) => (seconds === 0 ? "Fill" : `${seconds}s`);

export function PerformanceTab({ strategyId }: { strategyId: string }) {
  const { points, horizons: historyHorizons } = runPoints(strategyId);
  const [focus, setFocus] = useState<string | null>(null);
  const strategy = state.strategies.get(strategyId);
  const net = netMarkouts(strategy);
  // One list of horizons for both markout charts, so a horizon keeps its color.
  const horizons = historyHorizons.length
    ? historyHorizons
    : net.size ? Array.from(net.keys()).sort((a, b) => a - b) : DEFAULT_HORIZONS;
  const colorOf = (seconds: number) => horizonColor(Math.max(0, horizons.indexOf(seconds)), horizons.length);

  const range = (
    <Segmented label="Time range" value={state.prefs.chartRange} onChange={value => setPref("chartRange", value)} options={RANGES} />
  );
  const noFills = strategy?.fills != null && Number(strategy.fills) === 0;
  const markoutSeries: Series[] = noFills ? [] : historyHorizons.map((h, i) => ({
    key: `h${h}`,
    label: horizonLabel(h),
    color: colorOf(h),
    points: points.map(p => ({ t: p.t, v: Number(p.markouts?.[i]) })),
  }));
  const horizonPoints = horizons.map(h => ({ key: `h${h}`, label: horizonLabel(h), color: colorOf(h), value: net.get(h) ?? null }));
  // One precision for every horizon, so the figures line up: fewer decimals for bigger numbers.
  const biggest = Math.max(0, ...horizonPoints.map(p => Math.abs(p.value ?? 0)));
  const horizonDecimals = biggest >= 100 ? 0 : biggest >= 10 ? 1 : 2;
  const money = (v: number) => f.signed(v, 2);

  // The first card takes the wide slot; dropping one on the other trades them.
  const sortable = useSortable("performance", PERFORMANCE_CARDS, { label: id => PERFORMANCE_LABEL[id], swap: true });

  const markoutChart = (height: number) => (
    <TimeChart
      label="Cumulative markout by horizon"
      height={height}
      format={money}
      baseline={0}
      series={markoutSeries}
      emphasis={focus}
      empty={state.history.has(strategyId) ? "Markouts appear after the first fills" : "Loading history…"}
    />
  );
  const markoutCard = (
    <Card flush className="performance__card">
      <CardHeader title="Cumulative markout" subtitle="Net of fees" actions={range} reorder={sortable.reorder("markout")} />
      <div className="chart-pad chart-pad--fill">
        <FillHeight min={240}>{markoutChart}</FillHeight>
        {markoutSeries.length ? <Legend
          items={markoutSeries.map(s => ({ key: s.key, label: s.label, color: s.color, kind: "line" }))}
          active={focus}
          onHover={setFocus}
        /> : null}
      </div>
    </Card>
  );
  const horizonChart = (height: number) => (
    <HorizonChart
      label="Net markout at each horizon after the fill"
      height={height}
      format={v => f.signed(v, horizonDecimals)}
      points={horizonPoints}
      active={focus}
      onHover={setFocus}
    />
  );
  const horizonCard = (
    <Card flush className="performance__card">
      <CardHeader title="Markout by horizon" subtitle="This run, net of fees" reorder={sortable.reorder("horizon")} />
      <div className="chart-pad chart-pad--fill">
        <FillHeight min={240}>{horizonChart}</FillHeight>
      </div>
    </Card>
  );
  const cards: Record<string, ReactNode> = { markout: markoutCard, horizon: horizonCard };
  return (
    <div className="performance">
      {state.historyErrors.has(strategyId)
        ? <Notice live tone="warning">History unavailable. Charts may be incomplete. Retrying automatically.</Notice> : null}
      <div ref={sortable.container} className="performance__cards">
        {sortable.order.map(id => <div key={id} {...sortable.slot()}>{cards[id]}</div>)}
      </div>
      {sortable.live}
      <p className="footnote">Markouts are marked to the strategy's PnL mark. Good for watching this run; not comparable with research markouts, which use the microprice.</p>
    </div>
  );
}
