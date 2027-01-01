// A strategy's page before it is here: its cards where they will be, as wide
// and as tall, in the same grid. Kept beside the page, whose styles it shares.

import { Bone, Card, CardHeader, ChartBone, PageHeader, Skeleton, Tabs, cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { controlsEnabled } from "../../lib/api.ts";
import { state, tradedInstruments, type StrategyTab } from "../../lib/store.ts";
import { BookBone, BookRows } from "../books/BookSkeleton.tsx";
import { STRATEGY_TABS } from "./navigation.ts";
import "../charts.css";
import "./stats.css";
import "./cockpit.css";
import "./strategy.css";
import "./skeleton.css";

const FIGURES = ["PnL", "Volume", "Fees paid", "Submits / cancels", "Markout 16s", "Position"];

/** Rows of a stream: as many as it shows, each as tall. */
export function StreamBones() {
  return <>{[128, 116, 134, 120, 108, 130, 118, 126].map((width, i) => <span key={i} className="stream__row" aria-hidden="true"><Bone w={24} /><Bone w={width} /><Bone w={20} /></span>)}</>;
}

/** A couple of problems: how many there are, if any, is not known. */
export function ProblemBones() {
  return <div className="problem-bones" aria-hidden="true">{[0, 1].map(i => <span key={i} className="problem-bones__row"><Bone w={16} h={16} round /><span><Bone w={["70%", "56%"][i]} /><br /><Bone w={90} /></span></span>)}</div>;
}

/** Lines of a log, over the strip of when they were written. */
export function LogStripBone() {
  return (
    <div className="log-strip" aria-hidden="true">
      <div className="log-strip__track">
        {Array.from({ length: 60 }, (_, i) => <span key={i} className="log-strip__bin"><Bone className="log-bone" h={`${28 + ((i * 37) % 29)}%`} /></span>)}
      </div>
      <div className="log-strip__axis" />
    </div>
  );
}
export function LogBones() {
  return <>{Array.from({ length: 20 }, (_, i) => <span key={i} className="log__line" aria-hidden="true"><Bone w="12ch" /><Bone w={`${28 + ((i * 13) % 17)}ch`} /></span>)}</>;
}

/** The markout charts, before their code is here. */
export function PerformanceBones() {
  return (
    <div className="performance">
      <div className="performance__cards">
        {[["Cumulative markout", "Net of fees"], ["Markout by horizon", "This run, net of fees"]].map(([title, subtitle], i) => (
          <div key={title} className="ds-slot">
            <Card flush className="performance__card">
              <CardHeader title={title} subtitle={subtitle} />
              <div className="chart-pad chart-pad--fill">
                <ChartBone height={i ? 240 : 242} fill />
                {i ? null : <div className="ds-legend">{[60, 60, 60, 60, 60, 60].map((width, key) => <Bone key={key} w={width} />)}</div>}
              </div>
            </Card>
          </div>
        ))}
      </div>
      <p className="footnote"><Bone w="70%" /></p>
    </div>
  );
}

function SectionBones({ tab }: { tab: StrategyTab }) {
  if (tab === "performance") return <PerformanceBones />;
  if (tab === "log") {
    return (
      <Card flush>
        <CardHeader title="Log" actions={<Bone w={320} h={36} round />} />
        <LogStripBone />
        <div className="log log--waiting"><LogBones /></div>
      </Card>
    );
  }
  return (
    <Card flush>
      <CardHeader title={STRATEGY_TABS.find(item => item.value === tab)?.label} />
      <div className="section-bones">{[0, 1, 2, 3].map(i => <Bone key={i} w={`${92 - i * 9}%`} />)}</div>
    </Card>
  );
}

export function StrategySkeleton({ id }: { id: string }) {
  const strategy = state.strategies.get(id);
  const instrument = strategy ? tradedInstruments(strategy)[0] : undefined;
  const wide = instrument != null && state.prefs.expanded.includes(instrument);
  const tab = state.prefs.strategyTab;
  return (
    <Skeleton label={f.strategyName(id)} className="page page--strategy">
      <PageHeader
        compact
        title={<><Bone w={14} h={14} round />{f.strategyName(id)}</>}
        subtitle={<><Bone w={52} /><Bone w={67} /><Bone w={127} /></>}
        actions={<>{controlsEnabled ? <Bone w={250} h={30} round /> : null}<Bone w={30} h={30} round /><Bone w={30} h={30} round /></>}
      />
      <div className="strategy">
        <dl className="stats-strip">
          {FIGURES.map((label, i) => (
            <div key={label} className="stats-strip__item">
              <dt>{label}</dt><dd><Bone w={[96, 62, 58, 104, 70, 92][i]} /></dd><span className="stats-strip__sub"><Bone w={64} /></span>
            </div>
          ))}
          <div className="stats-strip__item stats-strip__item--wide">
            <dt>Drawdown</dt><dd><Bone w="70%" /></dd><span className="stats-strip__sub"><Bone w={120} /></span>
          </div>
        </dl>
        <div className="cockpit">
          <div className={cx("cockpit__market", wide && "cockpit__market--wide")}>
            {wide ? null : (
              <Card flush>
                <CardHeader title="Price chart" subtitle={<Bone w={110} />} actions={<Bone w={240} h={30} round />} />
                <div className="market-chart"><ChartBone className="market-canvas--chart" /><div className="ds-legend">{[62, 60, 68, 72, 72].map((width, key) => <Bone key={key} w={width} />)}</div></div>
              </Card>
            )}
            {wide ? <BookBone instrument={instrument} levels={state.prefs.bookLevels} wide /> : (
              <Card flush className="cockpit__book">
                <CardHeader title="Book" actions={<Bone w={120} h={22} />} />
                <BookRows levels={state.prefs.bookLevels} rowPx={20} />
              </Card>
            )}
          </div>
          <div className="cockpit__run">
            <Card flush className="cockpit__pnl"><CardHeader title="PnL" subtitle={<Bone w={150} />} actions={<Bone w={150} h={30} round />} /><ChartBone className="cockpit-chart-bone" /></Card>
            <Card flush className="cockpit__stream"><CardHeader title="Fills" subtitle={<Bone w={64} />} actions={<Bone w={110} h={30} round />} /><div className="stream-bones"><StreamBones /></div></Card>
            <Card flush className="cockpit__problems"><CardHeader title="Problems" /><ProblemBones /></Card>
          </div>
        </div>
        <section className="strategy__sections">
          <Tabs label="Strategy sections" items={STRATEGY_TABS} value={tab} onChange={() => {}} />
          <div className="strategy__tab"><SectionBones tab={tab} /></div>
        </section>
      </div>
    </Skeleton>
  );
}
