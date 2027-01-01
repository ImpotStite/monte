// The fleet at a glance: totals, what needs attention, and every strategy.
// Triage happens here; operating one strategy happens on its own page.

import { useEffect, useState, type ReactNode } from "react";
import {
  animateLayout, useArrivals, Button, Card, CardHeader, Checkbox, DataTable, NativeSelect, EmptyState, FilterPill, Icon, IconButton, Popover, SearchField, Segmented, StatusDot, cx, useAutoHeight, SectionLabel, moveRadioFocus,
  type Column,
} from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { modeTone } from "../../lib/health.ts";
import {
  countBySeverity, notConnected, now, setAcked, setHealthFilter, setInstrumentFilter, workspace, setPref, severityOf, state, strategyInstruments, tradedInstruments, ui, useTopics,
  STRATEGY_VIEWS, type StrategyView,
} from "../../lib/store.ts";
import { parseMarket, quoteOf, venueName } from "../../lib/market.ts";
import type { Alert, Severity, Strategy } from "../../lib/types.ts";
import { backendLabel, checkStrategyCount, controlsEnabled } from "../../lib/api.ts";
import { connectionActions } from "../../app/connection.ts";
import { useHeldOrder } from "../../app/heldOrder.ts";
import { navigate } from "../../app/router.ts";
import { COLUMNS, VIEW_LABEL, firstDirection, strategiesIn, onChosenMarkets, sortedStrategies } from "../strategies/model.tsx";
import { openAlert } from "../strategy/openAlert.ts";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { ModeState, SEVERITY_ICON, SEVERITY_LABEL, SeverityDot, StrategyTitle } from "../strategies/bits.tsx";
import { MODE_CHOICES, controlState, settableMode, useStrategyControl } from "../../app/controls.tsx";
import { addPanels } from "../markets/panels.ts";
import { metricWidth, visibleColumns } from "../../lib/strategyColumns.ts";
import { ColumnPicker } from "./ColumnPicker.tsx";
import { FleetCard } from "./FleetCard.tsx";
import "./overview.css";

/** How long the table stays unlocked: enough to work through the fleet, not enough to be forgotten open. */
const UNLOCK_MS = 5 * 60_000;

/**
 * The mode as its tag, and with the table unlocked the same tag as a menu.
 * A change asks for the same confirmation, and follows the same rules on old
 * data, as anywhere else.
 */
function ModeCell({ strategy, unlocked }: { strategy: Strategy; unlocked: boolean }) {
  const control = useStrategyControl();
  const pending = state.pending.get(strategy.strategy_id);
  const gate = controlState(strategy);
  const current = settableMode(strategy.mode);
  if (!unlocked) return <ModeState strategy={strategy} />;
  const name = f.strategyName(strategy.strategy_id);
  const own = { onClick: (event: { stopPropagation: () => void }) => event.stopPropagation(), onKeyDown: (event: { stopPropagation: () => void }) => event.stopPropagation() };
  if (pending) {
    return (
      <span className="mode-cell" {...own}>
        <ModeState strategy={strategy} />
        {/* A change on its way still leaves the way out open. */}
        {gate.busy && gate.allows("Stopped") && !(pending.kind === "mode" && pending.mode === "Stopped")
          ? <Button size="sm" variant="danger" onClick={() => void control.setMode(strategy, "Stopped")}>Stop</Button> : null}
      </span>
    );
  }
  return (
    <span className="mode-cell" {...own}>
      <NativeSelect
        className={cx("mode-select", `mode-select--${modeTone(strategy.mode)}`)}
        label={`Change mode of ${name}`}
        tip={gate.reason || undefined}
        value={current}
        disabled={!gate.allows("Stopped") && !gate.allows("Normal")}
        onChange={mode => { void control.setMode(strategy, mode); }}
        options={[
          // Off hours, paused: a mode the strategy is in but a control cannot set.
          ...(current ? [] : [{ value: "", label: f.modeLabel(strategy.mode), disabled: true }]),
          ...MODE_CHOICES.map(choice => ({ value: choice.mode as string, label: choice.mode === "Stopped" && current === "Stopped" ? "Stopped" : choice.label, disabled: choice.mode !== current && !gate.allows(choice.mode) })),
        ]}
      />
    </span>
  );
}

/**
 * Modes are locked until asked for, so a stray click on the table cannot
 * reach a strategy. Unlocking lasts a few minutes, or until the page is left.
 */
function useModeLock() {
  const [until, setUntil] = useState(0);
  const refused = controlsEnabled && Boolean(state.controlsRefused);
  const left = until - Date.now();
  const unlocked = controlsEnabled && !refused && left > 0;
  const tip = !controlsEnabled ? "This console is read-only. Start it with controls on to change modes here."
    : refused ? "The backend refuses controls, so modes cannot be changed."
      : unlocked ? "Lock modes again" : "Change modes from this table. Each change still asks to confirm.";
  const button = (
    <span data-tip={tip}>
      <Button
        size="sm"
        variant={unlocked ? "secondary" : "ghost"}
        icon={unlocked ? "unlock" : "lock"}
        disabled={!controlsEnabled || refused}
        aria-pressed={unlocked}
        aria-label={unlocked ? "Lock modes" : "Unlock modes"}
        onClick={() => setUntil(unlocked ? 0 : Date.now() + UNLOCK_MS)}
      >
        {unlocked ? <>Unlocked <span className="mode-lock__left">{f.countdown(left)}</span></> : "Modes locked"}
      </Button>
    </span>
  );
  return { unlocked, button };
}

/** Opens the markets a strategy trades and reads on the Markets page. */
function LadderButton({ strategy }: { strategy: Strategy }) {
  const instruments = strategyInstruments(strategy);
  if (!instruments.length) return null;
  const open = instruments.every(i => workspace().some(panel => panel.instrument === i));
  const name = f.strategyName(strategy.strategy_id);
  return (
    <IconButton
      icon="markets"
      size="sm"
      variant="ghost"
      className={cx("ladder-button", open && "is-open")}
      label={open ? `Show the instruments of ${name}` : `Open the ${instruments.length} ${f.plural(instruments.length, "instrument")} of ${name}`}
      onClick={event => {
        event.stopPropagation();
        addPanels(instruments);
        navigate({ page: "markets" });
      }}
    />
  );
}

/** One strategy's alerts, worst first: one line, since one thing going wrong often raises several. */
function AlertRow({ alerts, fresh }: { alerts: Alert[]; fresh: boolean }) {
  const [worst] = alerts;
  const titles = alerts.map(alert => alert.title).join(" · ");
  return (
    <li className={cx("alert-item", fresh && "is-new", worst.acked && "alert-item--acked")}>
      <button type="button" className={`alert-row alert-row--${worst.severity}`} onClick={() => openAlert(worst)}>
        {/* Acknowledged keeps its severity's shape, in grey: a check would read as healthy. */}
        <span className="alert-row__icon"><Icon name={SEVERITY_ICON[worst.severity]} size={16} /></span>
        <span className="alert-row__source">{f.strategyName(worst.strategyId)}</span>
        <span className="alert-row__title">{titles}</span>
        <span className="alert-row__detail" data-tip={alerts.map(alert => (alerts.length > 1 ? `${alert.title}: ${alert.detail}` : alert.detail)).join("\n")}>{worst.detail}</span>
        <span className="alert-row__age" data-tip={!worst.acked && worst.atLeast ? "Seen for this long; it may have begun earlier" : undefined}>
          {worst.acked ? "Acknowledged" : worst.since ? `${f.duration(now() - worst.since)}${worst.atLeast ? "+" : ""}` : ""}
        </span>
      </button>
      <IconButton
        icon={worst.acked ? "undo" : "check"}
        size="sm"
        variant="ghost"
        className="alert-item__ack"
        label={worst.acked ? "Count again" : "Acknowledge: stop counting until something changes"}
        onClick={event => {
          // The row leaves where it was, and those under it close the gap.
          animateLayout([event.currentTarget.closest("ul")], { exits: true });
          for (const alert of alerts) setAcked(alert, !worst.acked);
        }}
      />
    </li>
  );
}

/** Alerts by strategy, those acknowledged apart from those still open; both already come worst first. */
function byStrategy(alerts: Alert[]): { key: string; alerts: Alert[] }[] {
  const groups = new Map<string, Alert[]>();
  for (const alert of alerts) {
    const key = `${alert.acked ? "acked" : "open"}|${alert.strategyId}`;
    const group = groups.get(key);
    if (group) group.push(alert);
    else groups.set(key, [alert]);
  }
  return Array.from(groups, ([key, list]) => ({ key, alerts: list }));
}

/** Rows shown before the rest fold into one: a bad minute must not push the strategies off the screen. */
const ALERT_ROWS = 3;

/**
 * What needs the operator, and nothing else: with no alerts there is no card
 * and no space kept for one. The top bar's counts say that all is clear.
 */
function Alerts({ showAcked, still }: { showAcked: boolean; still: boolean }) {
  useTopics("alerts");
  // Alerts come and go; the table below glides to its place instead of jumping,
  // and stays where it is while someone is working in it.
  const box = useAutoHeight(still);
  const listed = byStrategy(showAcked ? state.alerts : state.alerts.filter(a => !a.acked));
  const fresh = useArrivals(listed.map(group => group.key));
  const [unfolded, setUnfolded] = useState(false);
  // One more than fits is shown: a line saying "1 more" would take its place.
  const folds = listed.length > ALERT_ROWS + 1;
  const rows = folds && !unfolded ? listed.slice(0, ALERT_ROWS) : listed;
  const rest = listed.slice(ALERT_ROWS);
  const restCritical = rest.filter(({ alerts: [worst] }) => worst.severity === "critical" && !worst.acked).length;
  return (
    <div ref={box} className="alerts">
      {listed.length ? (
        <div className="alerts__in">
          <Card flush aria-label="Alerts">
            <ul className="alert-list">
              {rows.map(group => <AlertRow key={group.key} alerts={group.alerts} fresh={fresh.has(group.key)} />)}
            </ul>
            {folds ? (
              <button type="button" className="alert-more" aria-expanded={unfolded} onClick={() => setUnfolded(!unfolded)}>
                <Icon name="chevronDown" size={16} />
                {unfolded ? "Show fewer" : <>{rest.length} more strategies{restCritical ? <span className="alert-more__critical">{restCritical} critical</span> : null}</>}
              </button>
            ) : null}
          </Card>
        </div>
      ) : <div />}
    </div>
  );
}

/**
 * One "Filter" control for the table: health and instruments. The button
 * names the filters that are on and a cross clears them all; inside, health
 * is one choice and instruments are a checklist, each instrument counting the
 * strategies in the current view that trade it.
 */
function StrategyFilter({ shown, counts, total }: { shown: StrategyView; counts: Record<Severity, number>; total: number }) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const chosen = ui.instrumentFilter;
  const health = ui.healthFilter;
  const strategies = strategiesIn(shown);
  const all = Array.from(new Set([
    ...Array.from(state.strategies.values()).flatMap(s => tradedInstruments(s)),
    ...(chosen ?? []),
  ])).sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
  const needle = query.trim().toLowerCase();
  const options = all.filter(instrument => !needle || instrument.toLowerCase().includes(needle));
  const active = (health ? 1 : 0) + (chosen ? 1 : 0);
  const summary = [
    health ? SEVERITY_LABEL[health] : null,
    chosen == null ? null : chosen.size === 1 ? parseMarket([...chosen][0]).pair : `${chosen.size} instruments`,
  ].filter(Boolean).join(" · ");
  const toggle = (instrument: string, on: boolean) => {
    const next = new Set(chosen ?? all);
    if (on) next.add(instrument);
    else next.delete(instrument);
    setInstrumentFilter(next.size === all.length && all.every(i => next.has(i)) ? null : next);
  };
  const clear = () => { setHealthFilter(null); setInstrumentFilter(null); };
  const trigger = (
    <span className="strategy-filter__trigger">
      <FilterPill size="sm" pressed={active > 0} onClick={() => setOpen(!open)} title={summary || "Filter by health or instrument"}>
        <Icon name="sliders" size={14} />
        {summary || "Filter"}
      </FilterPill>
      {active ? <IconButton icon="close" size="sm" variant="ghost" label="Clear filters" onClick={clear} /> : null}
    </span>
  );
  const healths: (Severity | null)[] = [null, "critical", "warning", "ok"];
  return (
    <Popover open={open} onClose={() => { setOpen(false); setQuery(""); }} label="Filter strategies" trigger={trigger} align="end">
      <div className="instrument-filter strategy-filter">
        <div className="strategy-filter__section">
          <SectionLabel>Health</SectionLabel>
          <div className="strategy-filter__health" role="radiogroup" aria-label="Health" onKeyDown={event => { const radio = moveRadioFocus(event); radio?.click(); }}>
            {healths.map(key => (
              <button
                key={key ?? "all"}
                type="button"
                className="strategy-filter__choice"
                role="radio"
                aria-checked={health === key}
                tabIndex={health === key ? 0 : -1}
                onClick={() => setHealthFilter(key)}
              >
                {key ? <StatusDot tone={key} /> : null}
                <span className="strategy-filter__label">{key ? SEVERITY_LABEL[key] : "Any"}</span>
                <span className="instrument-filter__count">{key ? counts[key] : total}</span>
              </button>
            ))}
          </div>
        </div>
        <div className="strategy-filter__section" role="group" aria-label="Instruments">
          <div className="instrument-filter__head">
            <SectionLabel>Instruments</SectionLabel>
            <Button size="sm" variant="ghost" onClick={() => setInstrumentFilter(new Set())}>Deselect all</Button>
            <Button size="sm" variant="ghost" onClick={() => setInstrumentFilter(null)}>Select all</Button>
          </div>
          <SearchField value={query} onChange={setQuery} placeholder="Search instruments" aria-label="Search instruments" />
          <div className="instrument-filter__list">
            {options.length === 0 ? <EmptyState size="inline" title="No instruments match" /> : null}
            {options.map(instrument => {
              const count = strategies.filter(s => tradedInstruments(s).includes(instrument)).length;
              return (
                <div key={instrument} className="instrument-filter__option">
                  <label>
                    <Checkbox checked={chosen == null || chosen.has(instrument)} onChange={event => toggle(instrument, event.target.checked)} />
                    <MarketName instrument={instrument} size="sm" />
                    <span className="instrument-filter__venue">{venueName(parseMarket(instrument).venue)}</span>
                    <span className="instrument-filter__count">{count}</span>
                  </label>
                  <Button size="sm" variant="ghost" className="instrument-filter__only" aria-label={`Only ${instrument}`} onClick={() => setInstrumentFilter(new Set([instrument]))}>Only</Button>
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </Popover>
  );
}

function EmptyStream() {
  const [result, setResult] = useState<number | "idle" | "checking" | null>("idle");
  const mismatch = typeof result === "number" && result > 0;
  const check = async () => {
    if (mismatch) {
      connectionActions.retryNow();
      setResult("idle");
      return;
    }
    setResult("checking");
    setResult(await checkStrategyCount());
  };
  return (
    <EmptyState icon="pulse" title="No strategies in the stream" action={
      <Button size="sm" variant="secondary" disabled={result === "checking"} onClick={check}>
        {mismatch ? "Reconnect stream" : result === "checking" ? "Checking…" : "Check backend"}
      </Button>
    }>
      <span role="status">
        {result === null ? "Could not read a valid snapshot. Check the connection and try again."
          : result === 0 ? "The backend also returned zero strategies. Verify the destination, strategy publishers and viewer subscriptions."
          : mismatch ? `The backend returned ${result} ${f.plural(result, "strategy", "strategies")}. Reconnect to request a fresh snapshot.`
          : "The backend is connected. Check its current strategy count against this stream."}
      </span>
    </EmptyState>
  );
}

function StrategiesCard({ acked, onHold }: { acked: ReactNode; onHold: (held: boolean) => void }) {
  const metrics = visibleColumns(state.prefs);
  useTopics("status", "history", metrics.includes("midOffset") ? "books" : "strategies");
  const { prefs } = state;
  const lock = useModeLock();
  // A filter or another list changes the row count: the table eases to it.
  const tableBox = useAutoHeight();
  const filter = ui.healthFilter;
  const shown = prefs.strategyView;
  const order = useHeldOrder(sortedStrategies(filter, shown, ui.instrumentFilter), s => s.strategy_id,
    [prefs.sort.key, prefs.sort.dir, shown, filter, ...(ui.instrumentFilter ?? ["any"])].join("|"));
  const { rows, held } = order;
  useEffect(() => onHold(held), [held, onHold]);
  const mixedQuotes = new Set(Array.from(state.strategies.values()).map(s => quoteOf(tradedInstruments(s)))).size > 1;
  const listed = strategiesIn(shown).filter(s => onChosenMarkets(s));
  const counts = countBySeverity(listed);
  const viewCounts = Object.fromEntries(STRATEGY_VIEWS.map(v => [v, ui.instrumentFilter
    ? strategiesIn(v).filter(s => onChosenMarkets(s)).length : strategiesIn(v).length])) as Record<StrategyView, number>;
  const hidden = state.strategies.size - listed.length;

  const columns: Column<Strategy>[] = [
    { key: "severity", header: <span className="sr-only">Severity</span>, sortable: true, restingDir: 1, title: "Sort by severity", width: 48, render: s => <SeverityDot severity={severityOf(s.strategy_id)} /> },
    {
      key: "name", header: "Strategy", sortable: true, width: 256,
      render: s => <span className="name-cell"><StrategyTitle strategy={s} markets={tradedInstruments(s)} link /><LadderButton strategy={s} /></span>,
    },
    { key: "mode", header: "Mode", sortable: true, width: 104, render: s => <ModeCell strategy={s} unlocked={lock.unlocked} /> },
    ...metrics.map(key => {
      const column = COLUMNS[key];
      return {
        key, header: column.header ?? column.label, title: column.title, sortable: true,
        width: mixedQuotes && (key === "pnl" || key === "volume") ? 132 : metricWidth(key),
        align: column.align ?? "left", render: s => column.render(s, mixedQuotes),
      } satisfies Column<Strategy>;
    }),
  ];

  const onSort = (key: string) => {
    const sort = prefs.sort;
    setPref("sort", { key, dir: sort.key === key ? (sort.dir === 1 ? -1 : 1) : firstDirection(key) });
  };

  return (
    <Card flush aria-labelledby="strategies-title">
      <CardHeader
        id="strategies-title"
        title="Strategies"
        subtitle={acked || order.waiting ? <>
          {acked}
          {order.waiting ? <span className="order-held" data-tip="Rows stay where they are while you are in the table. They sort again when you leave it.">Order held</span> : null}
        </> : null}
        actions={
          <>
            {lock.button}
            <Segmented<StrategyView>
              label="Show strategies"
              value={shown}
              onChange={value => setPref("strategyView", value)}
              options={STRATEGY_VIEWS.map(v => ({ value: v, label: <>{VIEW_LABEL[v].label} <span className="subtle">{viewCounts[v]}</span></>, title: VIEW_LABEL[v].hint }))}
            />
            <StrategyFilter shown={shown} counts={counts} total={listed.length} />
            <ColumnPicker />
          </>
        }
      />
      <div ref={tableBox} {...order.handlers("tbody")}>
      <DataTable
        label="Strategies"
        columns={columns}
        rows={rows}
        rowKey={s => s.strategy_id}
        sort={prefs.sort}
        onSort={onSort}
        selectedKey={prefs.selected}
        onRowClick={s => navigate({ page: "strategy", id: s.strategy_id })}
        className={cx("strategies-table", prefs.tableView === "overview" && prefs.sort.key !== "trend" && "strategies-table--fit")}
        empty={
          state.strategies.size === 0
            ? notConnected()
              ? <EmptyState icon="pulse" title="Cannot reach the backend">Nothing has arrived from {backendLabel} yet. The console keeps trying; strategies appear as soon as it answers.</EmptyState>
              : state.connection.lastEventMs == null
                ? <EmptyState icon="pulse" title={`Connecting to ${backendLabel}…`}>Strategies appear as soon as it answers.</EmptyState>
                : state.connection.state === "live" ? <EmptyStream key={state.connectionEpoch} />
                  : <EmptyState icon="pulse" title="Waiting for the backend to reconnect" />
            : shown !== "all" && state.connection.state !== "live"
              ? <EmptyState icon="pulse" title="Waiting for live data" action={<Button size="sm" onClick={() => setPref("strategyView", "all")}>Show all</Button>}>
                  Open All to see the last reported status of each strategy.
                </EmptyState>
            : <EmptyState icon="check" title={`No ${filter ? SEVERITY_LABEL[filter].toLowerCase() : ""} strategies ${shown === "all" ? "" : VIEW_LABEL[shown].label.toLowerCase()}`.replace(/\s+/g, " ").trim()}>
                {ui.instrumentFilter ? "Other instruments are filtered out. " : null}
                {hidden ? `${hidden} more under All${ui.instrumentFilter ? " instruments" : ""}.` : null}
              </EmptyState>
        }
      />
      </div>
    </Card>
  );
}

export function OverviewPage() {
  useTopics("alerts");
  const [showAcked, setShowAcked] = useState(false);
  const [still, setStill] = useState(false);
  const acked = state.alerts.filter(alert => alert.acked).length;
  return (
    <div className="page">
      <h1 className="sr-only">Overview</h1>
      <div className="overview">
        <FleetCard />
        <Alerts showAcked={showAcked} still={still} />
        <StrategiesCard onHold={setStill} acked={acked ? (
          <button type="button" className="acked-toggle" aria-expanded={showAcked} onClick={() => setShowAcked(!showAcked)}>
            {showAcked ? "Hide" : "Show"} {acked} acknowledged {f.plural(acked, "alert")}
          </button>
        ) : null} />
      </div>
    </div>
  );
}
