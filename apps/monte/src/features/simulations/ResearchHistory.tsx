import { useLayoutEffect, useRef } from "react";
import { Button, Card, CardHeader, Icon, Segmented, Tag } from "../../ds/index.ts";
import { plural } from "../../lib/format.ts";
import { setHistory } from "../../lib/simulations.ts";
import { PHASES, type HistoryGroup, type Phase } from "./research.ts";

const date = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });

export function PhaseTag({ phase = "unspecified" }: { phase?: Phase }) {
  return <Tag outline tone={phase === "out_of_sample" ? "accent" : "neutral"}
    title="Research phase declared by the author">{PHASES[phase]}</Tag>;
}

export function HistoryNav({ groups, history }: { groups: HistoryGroup[]; history?: string | null }) {
  const active = groups.find(group => group.key === history);
  const previous = useRef(history);
  const back = useRef<HTMLButtonElement>(null);
  const list = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const from = previous.current;
    previous.current = history;
    if (from === null && active) back.current?.focus();
    if (from != null && history === null) {
      const index = groups.findIndex(group => group.key === from);
      list.current?.querySelectorAll<HTMLButtonElement>(".sims__group")[Math.max(0, index)]?.focus();
    }
  }, [history, groups, active]);
  return (
    <>
      <div className="sims__history-nav">
        <Segmented label="History view" value={history === undefined ? "runs" : "groups"}
          options={[{ value: "runs", label: "Runs" }, { value: "groups", label: "By hypothesis" }]}
          onChange={value => setHistory(value === "runs" ? undefined : null)} />
        {active && <Button ref={back} variant="ghost" size="sm" icon="chevronLeft" onClick={() => setHistory(null)}>All hypotheses</Button>}
        {active && <h2 className="sims__question">{active.label}</h2>}
      </div>
      {history === null && <div ref={list}><Hypotheses groups={groups} /></div>}
    </>
  );
}

function Hypotheses({ groups }: { groups: HistoryGroup[] }) {
  return (
    <Card flush>
      <CardHeader title="Research history" subtitle="Latest experiment first" />
      {groups.map(group =>
        <button type="button" className="sims__group" key={group.key} onClick={() => setHistory(group.key)}>
          <span className="sims__group-copy">
            <span className="sims__question">{group.label}</span>
            <span className="muted">{group.ids.length} {plural(group.ids.length, "run")} · Latest {date.format(group.latest)}</span>
          </span>
          <span className="sims__meta">
            {Object.keys(PHASES).map(key => group.phases.has(key as Phase) && <PhaseTag key={key} phase={key as Phase} />)}
          </span>
          <Icon name="chevronRight" size={16} />
        </button>
      )}
    </Card>
  );
}
