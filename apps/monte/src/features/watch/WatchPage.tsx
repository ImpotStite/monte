// The watch window: the whole fleet in a few lines, for a small window kept
// above everything else (desktop) or a narrow tab. Calm while all is well:
// a row grows a second line only when it has an open alert, and the mode
// shows only when it is not Normal.

import { Meter, Name, cx, EmptyState } from "../../ds/index.ts";
import { focusMain, isDesktop } from "../../lib/desktop.ts";
import * as f from "../../lib/format.ts";
import { SEVERITY_RANK } from "../../lib/health.ts";
import { dataFrozen, notConnected, openAlerts, severityOf, state, useTopics } from "../../lib/store.ts";
import type { Alert, Strategy } from "../../lib/types.ts";
import { navigate, routeHref } from "../../app/router.ts";
import { alertHref, openAlert } from "../strategy/openAlert.ts";
import { SeverityDot } from "../strategies/bits.tsx";
import { drawdownGauge } from "../strategies/model.tsx";
import "./watch.css";

/** In the app, the status line is where the window is dragged from (it has no title bar). */
const DRAG = isDesktop ? { "data-tauri-drag-region": "" } : {};

/** Opens a strategy, at what its alert is about if it has one. */
function open(id: string, alert?: Alert) {
  // In the app the main window comes forward on that strategy; this one stays as it is.
  if (isDesktop) focusMain(alert ? alertHref(alert) : routeHref({ page: "strategy", id }));
  else if (alert) openAlert(alert);
  else navigate({ page: "strategy", id });
}

function ordered(): Strategy[] {
  return Array.from(state.strategies.values()).sort((a, b) =>
    SEVERITY_RANK[severityOf(a.strategy_id)] - SEVERITY_RANK[severityOf(b.strategy_id)]
    || f.strategyName(a.strategy_id).localeCompare(f.strategyName(b.strategy_id)));
}

function Status() {
  const open = openAlerts();
  const critical = open.filter(alert => alert.severity === "critical").length;
  const warnings = open.length - critical;
  const link = notConnected() ? "Not connected" : dataFrozen() ? "Disconnected" : state.connection.backendDegraded ? "Backend degraded" : null;
  const tone = link ? "frozen" : critical ? "critical" : warnings ? "warning" : "ok";
  return (
    <header className={cx("watch__status", `watch__status--${tone}`)} role="status" {...DRAG}>
      <span className="watch__status-dot" aria-hidden />
      {link ? <span className="watch__status-text">{link}</span> : (
        <span className="watch__status-text">
          {critical ? <span className="watch__count watch__count--critical">{critical} critical</span> : null}
          {warnings ? <span className="watch__count watch__count--warning">{warnings} {f.plural(warnings, "warning")}</span> : null}
          {!critical && !warnings ? "All clear" : null}
        </span>
      )}
      <span className="watch__status-meta">{state.strategies.size} strategies</span>
    </header>
  );
}

const MODE_TONE: Record<string, string> = { Stopped: "critical" };

function Row({ strategy }: { strategy: Strategy }) {
  const id = strategy.strategy_id;
  const alert = (state.alertsByStrategy.get(id) ?? []).find(item => !item.acked);
  const pnl = f.finite(strategy.pnl);
  const gauge = drawdownGauge(strategy);
  const mode = strategy.mode && strategy.mode !== "Normal" ? strategy.mode : null;
  return (
    <li>
      <button type="button" className={cx("watch__row", alert && `watch__row--${alert.severity}`)} onClick={() => open(id, alert)}>
        <SeverityDot severity={severityOf(id)} />
        <Name className="watch__name">{f.strategyName(id)}</Name>
        {mode ? <span className={cx("watch__mode", `watch__mode--${MODE_TONE[mode] ?? "warning"}`)}>{f.modeLabel(mode)}</span> : <span />}
        <span className={cx("watch__pnl", f.tone(pnl))}>{pnl == null ? "—" : f.signed(pnl, 2)}</span>
        <span className="watch__gauge">
          {gauge ? <Meter value={gauge.share} mark={gauge.reduce} tone={gauge.tone} label={gauge.label} /> : <span className="subtle">—</span>}
        </span>
        {alert ? (
          <span className="watch__alert">
            <span className="watch__alert-title">{alert.title}</span>
            {alert.detail ? <span className="watch__alert-detail"> · {alert.detail}</span> : null}
          </span>
        ) : null}
      </button>
    </li>
  );
}

export function WatchPage() {
  useTopics("strategies", "alerts", "status", "tick");
  const strategies = ordered();
  return (
    <div className="watch">
      <Status />
      {strategies.length ? (
        <ul className="watch__list">
          {strategies.map(strategy => <Row key={strategy.strategy_id} strategy={strategy} />)}
        </ul>
      ) : (
        <EmptyState size="sm" title="No strategy reporting yet" />
      )}
    </div>
  );
}
