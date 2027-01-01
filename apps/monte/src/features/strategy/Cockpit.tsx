// The strategy on one screen: the market it trades with its orders on it and
// the book beside, what the run has made, what is being filled or quoted, and
// what has gone wrong. Everything deeper is in the tabs under it.

import { useState } from "react";
import { Button, Card, CardHeader, EmptyState, FeedList, Icon, IconButton, Segmented, Skeleton, TimeChart, ScrollArea, cx, useArrivals } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { parseMarket } from "../../lib/market.ts";
import { latest } from "../../lib/orderLog.ts";
import { groupProblems } from "../../lib/problems.ts";
import { dataNow, setAcked, setLogFilter, setPref, state, tradedInstruments, useTopics } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { LadderCard, bookDecimals, toggleExpanded } from "../books/Ladder.tsx";
import { MarketChart } from "./MarketChart.tsx";
import { FillHeight } from "./FillHeight.tsx";
import { ProblemBones, StreamBones } from "./StrategySkeleton.tsx";
import { openAlert } from "./openAlert.ts";
import { openSection } from "./openSection.ts";
import { RANGES } from "./ranges.ts";
import { runPoints } from "./runHistory.ts";
import "./cockpit.css";

/** The traded market and its book. One market at a time: with several, one choice moves both. */
function Market({ strategy }: { strategy: Strategy }) {
  useTopics("books", "prefs", "tick");
  const markets = tradedInstruments(strategy);
  const [chosen, setChosen] = useState<string | null>(null);
  const instrument = chosen && markets.includes(chosen) ? chosen : markets[0];
  if (!instrument) return <Card><EmptyState icon="book" title="This strategy trades no instrument" /></Card>;
  const picker = markets.length > 1
    ? <Segmented label="Instrument" value={instrument} onChange={setChosen} options={markets.map(m => ({ value: m, label: parseMarket(m).pair || m, title: m }))} />
    : null;
  // Opened wide, the book brings its own chart on the same prices: one card says both.
  const wide = state.prefs.expanded.includes(instrument);
  return (
    <div className={cx("cockpit__market", wide && "cockpit__market--wide")}>
      {wide ? null : <MarketChart strategy={strategy} instrument={instrument} picker={picker} />}
      <div className="cockpit__book">
        {wide && picker ? <div className="cockpit__picker">{picker}</div> : null}
        <LadderCard
          key={instrument}
          instrument={instrument}
          strategyId={strategy.strategy_id}
          levels={state.prefs.bookLevels}
          role="traded"
          bare={!wide}
          expanded={wide}
          onToggleChart={() => toggleExpanded(instrument)}
        />
      </div>
    </div>
  );
}

/** What the run has made, against its high water mark: the gap between the lines is the drawdown. */
function Pnl({ strategy }: { strategy: Strategy }) {
  useTopics("history", "prefs");
  const id = strategy.strategy_id;
  const { points } = runPoints(id);
  const pnl = points.map(p => ({ t: p.t, v: Number(p.pnl ?? NaN) }));
  const hwm = points.map((p, i) => {
    const drawdown = f.finite(p.drawdown);
    return { t: p.t, v: drawdown == null ? NaN : pnl[i].v + Math.max(0, drawdown) };
  });
  const known = pnl.filter(p => Number.isFinite(p.v));
  const change = known.length > 1 ? known[known.length - 1].v - known[0].v : null;
  const worst = points.reduce((max, p) => Math.max(max, f.finite(p.drawdown) ?? 0), 0);
  const range = RANGES.find(r => r.value === state.prefs.chartRange);
  return (
    <Card flush className="cockpit__pnl" aria-label="PnL">
      <CardHeader
        title="PnL"
        subtitle={change == null ? null : <><span className={f.tone(change)}>{f.signed(change, 2)}</span> {range?.value ? `in ${range.label}` : "this run"} · worst drawdown {f.fixed(worst, 2)}</>}
        actions={<Segmented label="Time range" value={state.prefs.chartRange} onChange={value => setPref("chartRange", value)} options={RANGES} />}
      />
      <FillHeight min={200}>
        {height => (
          <TimeChart
            label="PnL against its high water mark"
            height={height}
            format={v => f.signed(v, 2)}
            baseline={0}
            series={[
              { key: "pnl", label: "PnL", color: "var(--color-pos)", points: pnl, signed: true, tag: true },
              { key: "hwm", label: "High water", color: "var(--color-text-subtle)", points: hwm, dashed: true },
            ]}
            empty={state.historyErrors.has(id) ? "History unavailable; trying again" : state.history.has(id) ? "PnL history appears after the strategy has run for a few seconds" : "Loading history…"}
          />
        )}
      </FillHeight>
    </Card>
  );
}

/** As many decimals as the market's tick has, as its book shows them. */
const decimalsOf = (instrument: string | null) =>
  (instrument && state.books.has(instrument) ? bookDecimals(state.books.get(instrument), state.market.get(instrument)?.tick) : undefined);

/** Its log has been asked for and has not come. */
const reading = (id: string) => (state.logStatus.get(id) ?? "loading") === "loading";

const STREAM_ROWS = 8;
const STREAM_ROW_PX = 28;

/** What is being filled, or, on the other side of the toggle, what is being quoted. */
function Stream({ strategy }: { strategy: Strategy }) {
  useTopics("log", "status", "tick");
  const id = strategy.strategy_id;
  const [show, setShow] = useState<"fills" | "orders">("fills");
  const events = latest(state.logs.get(id) ?? [], show, STREAM_ROWS + 1);
  const several = tradedInstruments(strategy).length > 1;
  return (
    <Card flush className="cockpit__stream" aria-label="Activity">
      <CardHeader
        title={show === "fills" ? "Fills" : "Orders"}
        subtitle={show === "fills" ? `${(Number(strategy.fills) || 0).toLocaleString("en-US")} this run` : `${(strategy.active_orders ?? []).length} open`}
        actions={<Segmented label="Stream" value={show} onChange={setShow} options={[{ value: "fills", label: "Fills" }, { value: "orders", label: "Orders" }]} />}
      />
      <FeedList
        key={show}
        label={show === "fills" ? "Latest fills" : "Latest orders"}
        items={events}
        rows={STREAM_ROWS}
        rowHeight={STREAM_ROW_PX}
        scope={id}
        keyOf={event => event.key}
        empty={reading(id) ? <Skeleton label="the log"><StreamBones /></Skeleton> : state.logStatus.get(id) === "error" ? "Log unavailable" : show === "fills" ? "No fills in the log yet" : "No orders in the log yet"}
        render={event => (
          <div className={cx("stream__row", show === "orders" && "stream__row--orders")}>
            {show === "orders" ? <span className={cx("stream__action", event.action === "Rejected" && "critical-text")}>{event.action}</span> : null}
            <span className={event.side === "buy" ? "bid-text" : "ask-text"}>{event.side === "buy" ? "Buy" : "Sell"}</span>
            <span className="stream__what">{f.quantity(event.quantity)}{several && event.instrument ? ` ${parseMarket(event.instrument).base}` : ""} <span className="subtle">@</span> {f.price(event.price, decimalsOf(event.instrument))}</span>
            <span className="stream__age" data-tip={`${f.clockMs(event.atMs)} UTC`}>{f.age(dataNow() - event.atMs).replace(" ago", "")}</span>
          </div>
        )}
      />
    </Card>
  );
}

const HOUR_MS = 3_600_000;

/** What needs a look: the alerts still open, then the last hour's errors and warnings by cause. */
function Problems({ strategy }: { strategy: Strategy }) {
  useTopics("alerts", "log", "tick");
  const id = strategy.strategy_id;
  const alerts = (state.alertsByStrategy.get(id) ?? []).filter(alert => !alert.acked);
  const problems = groupProblems(state.logs.get(id) ?? [], dataNow() - HOUR_MS);
  const fresh = useArrivals(problems.map(p => p.key), id);
  const total = problems.reduce((sum, p) => sum + p.count, 0);
  const openLog = () => {
    setLogFilter("errors");
    openSection("log");
  };
  return (
    <Card flush className="cockpit__problems" aria-label="Problems">
      <CardHeader
        title="Problems"
        subtitle={total ? `${total.toLocaleString("en-US")} last hour` : null}
        actions={total ? <Button size="sm" variant="ghost" iconRight="chevronRight" onClick={openLog}>Log</Button> : null}
      />
      {/* Only what an alert is gets announced; its detail holds numbers that change every second. */}
      <span className="sr-only" role="status">{alerts[0] ? `${alerts[0].severity}: ${alerts[0].title}` : "No open alerts"}</span>
      {alerts.length || problems.length ? (
        <ScrollArea as="ul" className="problems">
          {alerts.map(alert => (
            <li key={alert.key} className={cx("problem", "problem--alert", `problem--${alert.severity}`)}>
              <button type="button" className="problem__open" onClick={() => openAlert(alert)}>
                <Icon name={alert.severity === "critical" ? "critical" : "alert"} size={16} />
                <span className="problem__text"><b>{alert.title}</b><span data-tip={alert.detail}>{alert.detail}</span></span>
              </button>
              <IconButton icon="check" size="sm" variant="ghost" label="Acknowledge: stop counting it until it changes" onClick={() => setAcked(alert, true)} />
            </li>
          ))}
          {problems.map(problem => (
            <li key={problem.key} className={cx("problem", fresh.has(problem.key) && "is-new")}>
              <button type="button" className="problem__open" onClick={openLog}>
                <span className={cx("problem__count", problem.level === "error" ? "critical-text" : "warning-text")}>{problem.count > 999 ? "999+" : problem.count}</span>
                <span className="problem__text">
                  <span className="problem__title" data-tip={problem.title}>{problem.title}</span>
                  <span>{problem.action ? `${problem.action} · ` : ""}{f.age(dataNow() - problem.lastMs)}</span>
                </span>
              </button>
            </li>
          ))}
        </ScrollArea>
      ) : reading(id) ? <Skeleton label="problems"><ProblemBones /></Skeleton> : (
        <div className="problems-none">{state.logStatus.get(id) === "ready" ? <><Icon name="check" size={16} />Nothing in the last hour</> : "Log unavailable"}</div>
      )}
    </Card>
  );
}

export function Cockpit({ strategy }: { strategy: Strategy }) {
  return (
    <div className="cockpit">
      <Market strategy={strategy} />
      <div className="cockpit__run">
        <Pnl strategy={strategy} />
        <Stream strategy={strategy} />
        <Problems strategy={strategy} />
      </div>
    </div>
  );
}
