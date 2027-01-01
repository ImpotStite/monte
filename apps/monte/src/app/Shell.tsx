// The frame around every page: the navigation down the left, and a top bar
// with search, fleet health and connection.

import { useState, type ReactNode } from "react";
import { Button, Popover, cx, useHoverGlide, Icon, IconButton, KeyCombo, Name, StatusDot, type IconName, EmptyState } from "../ds/index.ts";
import * as f from "../lib/format.ts";
import { controlsEnabled } from "../lib/api.ts";
import { setArmed, trading } from "../lib/clickTrading.ts";
import { isDesktop } from "../lib/desktop.ts";
import { countBySeverity, dataFrozen, setHealthFilter, setInstrumentFilter, workspace, setPref, severityOf, state, useStore, useTopics } from "../lib/store.ts";
import type { Severity } from "../lib/types.ts";
import { sortedStrategies } from "../features/strategies/model.tsx";
import { SEVERITY_ICON, SEVERITY_LABEL } from "../features/strategies/bits.tsx";
import { useHeldOrder } from "./heldOrder.ts";
import { navigate, routeHref, type Route } from "./router.ts";
import { BrandMark } from "./BrandMark.tsx";
import { goBack, goForward, useHistoryReach } from "./history.ts";
import { connectionActions } from "./connection.ts";
import { refusalNote, recheckControls } from "./controls.tsx";
import { healthUnknown } from "./tabSignal.ts";
import { HealthButton } from "../features/health/Health.tsx";
import "./shell.css";

/** Light or dark, at the top bar's far right. */
export function ThemeToggle() {
  useTopics("prefs");
  const theme = state.prefs.theme;
  return (
    <IconButton
      icon={theme === "dark" ? "sun" : "moon"}
      variant="ghost"
      size="sm"
      label={theme === "dark" ? "Light theme" : "Dark theme"}
      shortcut="shift+t"
      onClick={() => setPref("theme", theme === "dark" ? "light" : "dark")}
    />
  );
}

// ---------- Side navigation: the pages, every strategy, and settings ----------

function NavLink({ route, to, icon, label, kbd, children }: {
  route: Route;
  to: Route;
  icon: IconName;
  label: string;
  kbd?: string;
  children?: ReactNode;
}) {
  const active = route.page === to.page && (to.page !== "strategy" || (route.page === "strategy" && route.id === to.id));
  return (
    <a
      className={cx("sidenav__link", active && "sidenav__link--active")}
      href={routeHref(to)}
      aria-current={active ? "page" : undefined}
      data-tip={label}
      data-kbd={kbd}
    >
      <Icon name={icon} size={18} />
      <span className="sidenav__label">{label}</span>
      {children}
    </a>
  );
}

/**
 * Pages at the top, every strategy under them by worst alert (its dot says
 * how it is, even folded), settings and the fold at the foot. Folded, it
 * keeps its icons and dots and loses its words.
 */
/** In the desktop app the bar is the window's title bar: its empty parts move the window, and a double click zooms it. */
const DRAG = isDesktop ? { "data-tauri-drag-region": "" } : {};

export function SideNav({ route }: { route: Route }) {
  useTopics("strategies", "alerts", "prefs");
  // Read on every store change, so the dots turn grey once the freeze's grace runs out.
  const unknown = useStore(healthUnknown);
  const folded = state.prefs.navCollapsed;
  const { sort } = state.prefs;
  const order = useHeldOrder(sortedStrategies(null), s => s.strategy_id, `${sort.key}|${sort.dir}`);
  const strategies = order.rows;
  const { glide, box } = useHoverGlide(".sidenav__link, .sidenav__fold", ".sidenav__link--active");
  const brand = (
    <a href="#/overview" className="brand sidenav__brand" aria-label="monte overview">
      <BrandMark />
    </a>
  );
  return (
    <aside className="sidenav" aria-label="Navigation">
      {/* In the app the window's buttons sit up here, and the mark moves into the card. */}
      {isDesktop ? <div className="sidenav__titlebar" {...DRAG} /> : brand}
      <nav className="sidenav__card" aria-label="Pages" {...box}>
        <span ref={glide} className="sidenav__glide" aria-hidden="true" />
        {isDesktop ? brand : null}
        <NavLink route={route} to={{ page: "overview" }} icon="overview" label="Overview" kbd="g o" />
        <NavLink route={route} to={{ page: "markets" }} icon="markets" label="Instruments" kbd="g i">
          {workspace().length ? <span className="sidenav__count">{workspace().length}</span> : null}
        </NavLink>
        <NavLink route={route} to={{ page: "simulations" }} icon="flask" label="Simulations" kbd="g m" />
        <div className="sidenav__section" id="sidenav-strategies">
          <span className="sidenav__heading">Strategies</span>
          <span className="sidenav__count">{strategies.length}</span>
        </div>
        <div className="sidenav__strategies" role="list" aria-labelledby="sidenav-strategies" {...order.handlers()}>
          {strategies.map(s => {
            const active = route.page === "strategy" && route.id === s.strategy_id;
            // Frozen data keeps its last colours; they would claim a health nobody knows.
            const severity = unknown ? null : severityOf(s.strategy_id);
            return (
              <div key={s.strategy_id} role="listitem" className="sidenav__item">
                <a
                  href={routeHref({ page: "strategy", id: s.strategy_id })}
                  className={cx("sidenav__link", "sidenav__strategy", active && "sidenav__link--active")}
                  aria-current={active ? "page" : undefined}
                  data-tip={folded ? `${f.strategyName(s.strategy_id)} · ${f.signed(s.pnl, 2)}` : undefined}
                >
                  <span className="sidenav__dot"><StatusDot tone={severity ?? "neutral"} /></span>
                  <Name className="sidenav__label">{f.strategyName(s.strategy_id)}</Name>
                  {/* The dot's colour, in words, for a screen reader. */}
                  {severity === "critical" || severity === "warning" ? <span className="sr-only">, {SEVERITY_LABEL[severity]}</span>
                    : unknown ? <span className="sr-only">, health unknown</span> : null}
                </a>
              </div>
            );
          })}
          {strategies.length === 0 ? <div role="listitem"><EmptyState size="inline" className="sidenav__none" title="None reporting yet" /></div> : null}
        </div>
        <div className="sidenav__foot">
          <NavLink route={route} to={{ page: "settings" }} icon="sliders" label="Settings" kbd="g ," />
          <button
            type="button"
            className="sidenav__fold"
            aria-label={folded ? "Unfold the navigation" : "Fold the navigation"}
            aria-expanded={!folded}
            data-tip={folded ? "Unfold the navigation" : "Fold the navigation"}
            data-kbd="mod+b"
            onClick={() => setPref("navCollapsed", !folded)}
          >
            <Icon name="sidebar" size={18} />
          </button>
        </div>
      </nav>
    </aside>
  );
}

/** Strategies by worst alert. Always in view, so trouble elsewhere is never missed. */

function FleetPulse() {
  const unknown = useStore(healthUnknown);
  const counts = countBySeverity(state.strategies.values());
  // The counts are the whole fleet, so the table they open must be too: no
  // market filter, and every strategy (an ok one may be offline).
  const go = (severity: Severity) => {
    setInstrumentFilter(null);
    setPref("strategyView", "all");
    setHealthFilter(severity);
    navigate({ page: "overview" });
  };
  if (unknown) {
    // The last counts would read as current: say instead that nobody knows.
    return (
      <div className="pulse pulse--unknown" role="img" aria-label="Health unknown: data frozen" data-tip="Health unknown: data frozen">
        {(["critical", "warning", "ok"] as Severity[]).map(severity => (
          <span key={severity} className="pulse__item" aria-hidden>
            <Icon name={SEVERITY_ICON[severity]} size={13} className="pulse__icon" />
            <span>—</span>
          </span>
        ))}
      </div>
    );
  }
  return (
    <div className="pulse" role="group" aria-label="Fleet health">
      {(["critical", "warning", "ok"] as Severity[]).map(severity => (
        <button
          key={severity}
          type="button"
          className={cx("pulse__item", `pulse__item--${severity}`, counts[severity] === 0 && "pulse__item--zero")}
          data-tip={`${counts[severity]} ${SEVERITY_LABEL[severity].toLowerCase()}: show them`}
          aria-label={`${counts[severity]} ${SEVERITY_LABEL[severity].toLowerCase()}: show them`}
          onClick={() => go(severity)}
        >
          {/* A shape as well as a colour, so the three read apart without colour. */}
          <Icon name={SEVERITY_ICON[severity]} size={13} className={`pulse__icon pulse__icon--${severity}`} />
          <span>{counts[severity]}</span>
        </button>
      ))}
    </div>
  );
}

/** Back and forward, search in the middle; fleet health, connection and theme on the right. */
export function TopBar({ onSearch }: { onSearch: () => void }) {
  // "status": a refusal of controls, set or lifted, changes the controls pill.
  useTopics("strategies", "alerts", "prefs", "trading", "status");
  return (
    <header className="topbar topbar--nav" {...DRAG}>
      {/* Three columns: the arrows end the left one, search is centred, health ends the right one. */}
      <div className="topbar__side topbar__side--start" {...DRAG}>
        <HistoryArrows />
      </div>
      <button type="button" className="search-pill" onClick={onSearch} aria-label="Search or run a command" aria-keyshortcuts="Meta+K Control+K /">
        <Icon name="search" size={16} />
        <span className="search-pill__label">Search strategies, instruments, actions…</span>
        <KeyCombo keys="mod+k" />
      </button>
      <div className="topbar__side topbar__side--end" {...DRAG}>
        <FleetPulse />
        <HealthButton />
        {trading.armed ? (
          <button type="button" className="status-pill status-pill--trading" onClick={() => setArmed(false)} aria-label="Click trading armed: disarm" data-tip="Orders can be placed from a book's price grid. Click to disarm.">
            <Icon name="target" size={14} />
            <span className="status-pill__text">Click trading</span>
            <Icon name="close" size={12} />
          </button>
        ) : null}
        <ControlStatus />
        <ThemeToggle />
      </div>
    </header>
  );
}

function ControlStatus() {
  const [open, setOpen] = useState(false);
  const label = !controlsEnabled ? "Read only" : state.controlsRefused ? "Refused"
    : state.access === "available" ? "Controls on" : state.access === "checking" ? "Checking" : "Unverified";
  const detail = !controlsEnabled ? "Controls are disabled in this console."
    : state.controlsRefused ? refusalNote(state.controlsRefused)
    : state.access === "available" ? "Access verified. Each strategy also needs a current status."
    : "Only Stop can be requested while access is unverified.";
  return <Popover open={open} onClose={() => setOpen(false)} label="Execution and controls"
    trigger={<button type="button" className="status-pill status-pill--controls" onClick={() => setOpen(!open)}
      aria-label={["Execution", state.environment, label].join(" · ")}>
      <Icon name={state.access === "available" ? "bolt" : "shield"} size={14} />
      {state.environment}<span className="status-pill__text">· {label}</span>
    </button>}>
    <div className="control-status">
      <b>Execution · {state.environment}</b>
      <p>{state.environment === "Mock" ? "Synthetic strategies and controls." : state.environment === "Unknown"
        ? "Execution mode was not reported. Treat controls as real." : "Check the strategy’s execution mode before sending a control."}</p>
      <b>{label}</b><p>{detail}</p>
      {controlsEnabled && state.access !== "available" ? <Button size="sm" disabled={state.access === "checking"} onClick={() => void recheckControls()}>Check again</Button> : null}
    </div>
  </Popover>;
}

/** Back and forward through the pages seen, as ⌘[ and ⌘] do. */
function HistoryArrows() {
  const reach = useHistoryReach();
  return (
    <span className="history-arrows">
      <IconButton icon="arrowLeft" variant="ghost" size="sm" label="Back" shortcut="mod+[" disabled={!reach.back} onClick={goBack} />
      <IconButton icon="arrowRight" variant="ghost" size="sm" label="Forward" shortcut="mod+]" disabled={!reach.forward} onClick={goForward} />
    </span>
  );
}

/**
 * Says, over the page and without moving it, that what is on screen has
 * stopped updating: since when, why, and when the console tries again. The
 * page under it is dimmed by `shell--frozen`.
 */
export function ConnectionBanner() {
  useTopics("status", "tick");
  const { connection } = state;
  const neverConnected = connection.state === "down" && connection.lastEventMs == null;
  if (!dataFrozen() && !neverConnected) return null;
  const last = connection.lastEventMs;
  const wait = connection.retryAt != null ? Math.max(0, Math.ceil((connection.retryAt - Date.now()) / 1000)) : null;
  // The stream is up but the backend lost its market data: events still
  // arrive, so the last event is always now. What stopped is the prices,
  // since the connection left live; strategy status keeps coming.
  const degraded = connection.state === "degraded";
  return (
    <div className={cx("connection-banner", degraded && "connection-banner--degraded")}>
      <Icon name={degraded ? "alert" : "critical"} size={16} />
      <span className="connection-banner__text">
        {/* Announced once; the countdown under it changes every second and is not. */}
        <b role="alert">{connection.message || "No updates from the backend"}</b>
        <span aria-live="off">
          {degraded
            ? <>Market data lost at {f.clock(connection.sinceMs)} UTC, {f.age(Date.now() - connection.sinceMs)}. Prices and books are not updating; strategy status still is.</>
            : last == null
              ? "Nothing received yet."
              : <>Data frozen at {f.clock(last)} UTC, {f.age(Date.now() - last)}.</>}
          {degraded ? "" : wait != null ? (wait > 0 ? ` Retrying in ${wait}s.` : " Retrying now…") : connection.state === "down" ? " Retrying…" : ""}
        </span>
      </span>
      {connection.state === "down" ? <Button size="sm" variant="ghost" onClick={() => connectionActions.retryNow()}>Retry now</Button> : null}
    </div>
  );
}
