import { Bone, Card, CardHeader, ChartBone, PageHeader, Skeleton, Stack, Stat, StatGroup, Tabs, Tag } from "../../ds/index.ts";
import { state } from "../../lib/store.ts";
import "../charts.css";
import "../strategy/strategy.css";
import "./skeleton.css";

const COLUMNS = [16, 60, 96, 112, 60, 54, 34, 44, 34, 34, 48];

/** The runs, before the list is read: how many there are is not known. */
export function RunBones() {
  return (
    <>
      {[3, 2].map(cases => (
        <Card key={cases} flush>
          <CardHeader title={<Bone w={130} />} subtitle={<Bone w={320} />} />
          <div className="run-bones">
            {Array.from({ length: cases + 1 }, (_, row) => (
              <div key={row} className="run-bones__row">{COLUMNS.map((width, i) => <span key={i}>{row || i > 0 ? <Bone w={row ? width : Math.min(width, 56)} /> : null}</span>)}</div>
            ))}
          </div>
        </Card>
      ))}
    </>
  );
}

export function SimulationsSkeleton() {
  return (
    <Skeleton label="simulations" className="page">
      <PageHeader title="Simulations" subtitle={<><Tag outline>Not live</Tag><Bone w={260} /></>} actions={<><Bone w={64} h={30} round /><Bone w={156} h={36} round /></>} />
      <Stack gap={4}>
        {/* The local runner is only offered beside the synthetic backend. */}
        {state.environment === "Mock" ? <Card flush className="runner-bones"><Bone w={124} /><Bone w={220} /></Card> : null}
        <RunBones />
      </Stack>
    </Skeleton>
  );
}

const FIGURES = ["PnL", "Max drawdown", "Fills", "Passive", "Rejects", "Max position"];

export function SimulationSkeleton({ id }: { id: string }) {
  return (
    <Skeleton label="the case" className="page page--simulation">
      <PageHeader compact title={id.split("--").pop() ?? id} subtitle={<><Tag outline>Simulation</Tag><Bone w={120} /><Bone w={106} /><Bone w={140} /></>} actions={<><Bone w={136} h={36} round /><Bone w={36} h={36} round /></>} />
      <Card><StatGroup min={150}>{FIGURES.map(label => <Stat key={label} label={label} value={<Bone w={80} />} sub={<Bone w={110} />} />)}</StatGroup></Card>
      <section className="strategy__sections">
        <Tabs label="Simulation sections" items={[{ value: "performance", label: "Performance" }, { value: "fills", label: "Fills" }, { value: "activity", label: "Activity" }]} value="performance" onChange={() => {}} />
        <div className="strategy__tab">
          <Card flush><CardHeader title="PnL" subtitle="Against its high water mark, with the drawdown beneath" /><div className="chart-pad"><ChartBone height={385} /></div></Card>
          <div className="case-bones">
            {["Where the PnL came from", "By day"].map(title => <Card key={title} flush><CardHeader title={title} /></Card>)}
          </div>
          <Card flush className="case-price"><CardHeader title={<Bone w={90} />} /></Card>
        </div>
      </section>
    </Skeleton>
  );
}
