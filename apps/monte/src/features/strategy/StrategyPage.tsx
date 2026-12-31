// One strategy, to operate it: its mode and figures, the market it trades and
// how the run goes on one screen, then its markouts, orders, log and controls.

import { Badge, Button, EmptyState, IconButton, PageHeader, Skeleton, Tabs, type TabItem } from "../../ds/index.ts";
import { Suspense, useEffect } from "react";
import * as f from "../../lib/format.ts";
import { telemetry } from "../../lib/health.ts";
import { dataFrozen, dataNow, now, setPref, severityOf, state, ui, useTopics, type StrategyTab } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { navigate } from "../../app/router.ts";
import { deferred } from "../../app/deferred.tsx";
import { canPopOut, popOut } from "../../app/popout.ts";
import { ModeState, SeverityDot, TelemetryLabel, statusClock } from "../strategies/bits.tsx";
import { STRATEGY_TABS, neighbour } from "./navigation.ts";
import { StatsStrip } from "./StrategyStats.tsx";
import { Cockpit } from "./Cockpit.tsx";
import { ModeControl, canControl } from "./ModeControl.tsx";
import { OrdersTab } from "./OrdersTab.tsx";
import { LogTab } from "./LogTab.tsx";
import { ControlsTab } from "./ControlsTab.tsx";
import { PerformanceBones, StrategySkeleton } from "./StrategySkeleton.tsx";
import { openSection } from "./openSection.ts";
import "../charts.css";
import "./strategy.css";

const PerformanceTab = deferred(() => import("./PerformanceTab.tsx").then(m => m.PerformanceTab));
PerformanceTab.preload();

/** What the cockpit has no room for: markouts, every order, the whole log and the controls. */
function SectionTabs({ strategy }: { strategy: Strategy }) {
  const id = strategy.strategy_id;
  const tab = state.prefs.strategyTab;
  const unread = state.unreadErrors.get(id) ?? 0;
  const tabs: TabItem<StrategyTab>[] = STRATEGY_TABS.map(item => ({
    ...item,
    badge: item.value === "log" && unread ? <Badge title={`${unread} unread errors`}>{unread}</Badge> : undefined,
  }));
  return (
    <section className="strategy__sections" aria-label="Strategy sections">
      <Tabs label="Strategy sections" items={tabs} value={tab} onChange={value => setPref("strategyTab", value)} />
      <div className="strategy__tab" role="tabpanel" id="strategy-section" tabIndex={-1} aria-label={STRATEGY_TABS.find(item => item.value === tab)?.label as string | undefined}>
        {/* Fade the contents without reserving the previous tab's scroll range. */}
        <div key={tab} className="motion-enter">
          {tab === "performance" ? <Suspense fallback={<Skeleton label="charts"><PerformanceBones /></Skeleton>}><PerformanceTab strategyId={id} /></Suspense> : null}
          {tab === "orders" ? <OrdersTab strategy={strategy} /> : null}
          {tab === "log" ? <LogTab strategyId={id} /> : null}
          {tab === "controls" ? <ControlsTab strategy={strategy} /> : null}
        </div>
      </div>
    </section>
  );
}

/**
 * When the run started, if known. The console knows it exactly only when it
 * saw the new session start; otherwise the backend's history begins when the
 * backend first saw the run, so the run is at least that old.
 */
function runStart(strategyId: string): { at: number; exact: boolean } | null {
  const restarted = state.restarts.get(strategyId);
  if (restarted != null) return { at: restarted, exact: true };
  const first = state.history.get(strategyId)?.points?.[0];
  return first ? { at: Number(first.timestamp_ns) / 1e6, exact: false } : null;
}

/** Under this a status is simply current: tenths of a second ticking by would be motion with nothing to say. */
const FRESH_MS = 2000;

export function StrategyPage({ id }: { id: string }) {
  useTopics("strategies", "alerts", "tick", "prefs", "history", "status");
  const strategy = state.strategies.get(id);
  const ready = strategy != null;
  // Opened by an alert: go on to what it is about.
  useEffect(() => {
    const at = ui.arriveAt;
    if (!ready || at?.id !== id) return;
    ui.arriveAt = null;
    openSection(at.section);
  }, [ready, id]);
  // On the way: its place is kept until the first status, or until there is no connection to wait for.
  if (!strategy && !state.strategies.size && state.connection.state === "connecting") return <StrategySkeleton id={id} />;
  if (!strategy) {
    return (
      <div className="page">
        <EmptyState
          icon="strategy"
          title={state.strategies.size ? `No strategy called ${f.strategyName(id)}` : "Waiting for strategies…"}
          action={<Button onClick={() => navigate({ page: "overview" })}>Back to overview</Button>}
        >
          {state.strategies.size ? "It may have stopped publishing its status." : null}
        </EmptyState>
      </div>
    );
  }
  const tele = telemetry(strategy, dataNow());
  const start = runStart(id);
  const prev = neighbour(id, -1);
  const next = neighbour(id, 1);
  const goPrev = () => prev && navigate({ page: "strategy", id: prev });
  const goNext = () => next && navigate({ page: "strategy", id: next });
  return (
    <div className="page page--strategy">
      <PageHeader
        compact
        title={
          <>
            <SeverityDot severity={severityOf(id)} />
            {f.strategyName(id)}
          </>
        }
        subtitle={
          <>
            <TelemetryLabel strategy={strategy} />
            {/* With controls on, the mode is in the switch at the other end of this line. */}
            {canControl() && !state.pending.has(id) ? null : <ModeState strategy={strategy} />}
            {/* Frozen, the age would stop at the last update and look current: the time says what it is. */}
            <span>{tele.ageMs == null ? "Status never received" : dataFrozen() ? `Status as of ${statusClock(strategy) ?? "—"}` : tele.ageMs < FRESH_MS ? "Status now" : `Status ${f.age(tele.ageMs)}`}</span>
            {/* Not reporting, the run may be long over: only its last status is known. */}
            {start && tele.state === "online" ? <span data-tip={start.exact ? undefined : "Counted from when the backend first saw this run"} tabIndex={start.exact ? undefined : 0}>{start.exact ? "Running for" : "Up for at least"} {f.duration(now() - start.at)}</span> : null}
          </>
        }
        actions={
          <>
            <ModeControl strategy={strategy} />
            <IconButton size="sm" variant="ghost" icon="chevronUp" label="Previous strategy" shortcut="k" disabled={!prev || prev === id} onClick={goPrev} />
            <IconButton size="sm" variant="ghost" icon="chevronDown" label="Next strategy" shortcut="j" disabled={!next || next === id} onClick={goNext} />
            {canPopOut ? <IconButton size="sm" variant="ghost" icon="popout" label="Open in a new window" shortcut="mod+n" onClick={() => popOut({ page: "strategy", id })} /> : null}
          </>
        }
      />
      <div className="strategy">
        <StatsStrip strategy={strategy} />
        <Cockpit strategy={strategy} />
        <SectionTabs strategy={strategy} />
      </div>
    </div>
  );
}
