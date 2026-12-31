// The drawer: a small monte on a screen edge. Folded, a tab that says how
// the fleet is; open, a panel with every strategy and, for the one chosen,
// what is needed to judge it and acknowledge its alerts. Changing modes or
// limits stays in the main window, with its confirmations.

import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Button, Icon, IconButton, Name, RollingNumber, RollingText, Sparkline, cx, reducedMotion, prefersReducedMotion, EmptyState } from "../../ds/index.ts";
import { clamp01, riskInk } from "../strategies/riskInk.ts";
import { focusMain, toggleDrawer } from "../../lib/desktop.ts";
import * as f from "../../lib/format.ts";
import { SEVERITY_RANK, telemetry, isStopped } from "../../lib/health.ts";
import { parseMarket, quoteOf, sumByCurrency } from "../../lib/market.ts";
import {
  dataFrozen, dataNow, notConnected, openAlerts, setAcked, severityOf, state, tradedInstruments, useTopics,
} from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { routeHref } from "../../app/router.ts";
import { GLYPH_PATH, GLYPH_VIEWBOX } from "../../app/BrandMark.tsx";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { SeverityDot } from "../strategies/bits.tsx";
import { drawdownGauge } from "../strategies/model.tsx";
import { useDrawer } from "./useDrawer.ts";
import { TAB, islandShare, shapeFromSize, type Rect } from "../../lib/drawerMotion.ts";
import "./drawer.css";

type Tone = "critical" | "warning" | "frozen" | "ok";

function fleet() {
  const open = openAlerts();
  const critical = open.filter(alert => alert.severity === "critical").length;
  const warnings = open.length - critical;
  const link = notConnected() ? "Not connected" : dataFrozen() ? "Disconnected" : state.connection.backendDegraded ? "Backend degraded" : null;
  const at = dataNow();
  const strategies = Array.from(state.strategies.values());
  // Not reporting is never all clear, even with its alert acknowledged.
  const offline = strategies.filter(s => telemetry(s, at).state === "offline").length;
  const stale = strategies.filter(s => telemetry(s, at).state === "stale").length;
  const tone: Tone = link ? "frozen" : critical ? "critical" : warnings || offline || stale ? "warning" : "ok";
  const pnl = sumByCurrency(strategies
    .filter(s => telemetry(s, at).state !== "offline")
    .map(s => ({ currency: quoteOf(tradedInstruments(s)), amount: f.finite(s.pnl) })));
  return { open: open.length, critical, warnings, offline, stale, link, tone, pnl };
}

function ordered(): Strategy[] {
  return Array.from(state.strategies.values()).sort((a, b) =>
    SEVERITY_RANK[severityOf(a.strategy_id)] - SEVERITY_RANK[severityOf(b.strategy_id)]
    || f.strategyName(a.strategy_id).localeCompare(f.strategyName(b.strategy_id)));
}

const openInMonte = (id?: string) => focusMain(id ? routeHref({ page: "strategy", id }) : "#/overview");

// ---------- folded ----------

const slot = (i: number) => ({ ["--i" as string]: i });

/**
 * The tab's shape, 0 standing to 1 lying, read from the window's own size as
 * it is drawn, so the content turns in step with the window, frame by frame.
 */
function useShape(island: Rect | null, expanded: boolean, notched: boolean) {
  useEffect(() => {
    const root = document.documentElement;
    const update = () => {
      root.style.setProperty("--tab-t", shapeFromSize(window.innerWidth, window.innerHeight).toFixed(4));
      // How far into the notch's island it is, read from its width the same way: 0 a tab, 1 the island.
      const n = expanded ? (notched ? 1 : 0) : island ? islandShare(window.innerWidth, island) : 0;
      root.style.setProperty("--island-n", n.toFixed(4));
      // How far open, from the folded shape's thickness: the corners round out as the window grows, never in a step.
      const thin = notched && island ? island.h : TAB.short;
      const grow = Math.min(1, Math.max(0, (Math.min(window.innerWidth, window.innerHeight) - thin) / 120));
      root.style.setProperty("--grow", grow.toFixed(4));
    };
    update();
    window.addEventListener("resize", update);
    return () => {
      window.removeEventListener("resize", update);
      root.style.removeProperty("--tab-t");
      root.style.removeProperty("--island-n");
      root.style.removeProperty("--grow");
    };
  }, [island, expanded, notched]);
}

function Tab({ edge, tone, open, critical, link, pnl, island, dragging, handlers }: {
  edge: string;
  tone: Tone;
  open: number;
  /** Critical alerts: still marked while the tab is greyed by a lost link. */
  critical: number;
  /** What is wrong with the link to the backend, if anything. */
  link: string | null;
  /** The fleet's PnL, shown in the island's right ear. */
  pnl: number | null;
  /** The screen has a notch: the tab can grow into its island. */
  island: boolean;
  dragging: boolean;
  handlers: ReturnType<typeof useDrawer>["tab"];
}) {
  return (
    <div
      className={cx(
        "drawer-tab",
        `drawer-tab--${edge}`,
        `drawer-tab--${tone}`,
        // The way into the screen, in the grip's own (unturned) frame: right for left and top, left for right and bottom.
        edge === "left" || edge === "top" ? "drawer-tab--in-fwd" : "drawer-tab--in-back",
        dragging && "is-dragging",
        tone === "frozen" && critical > 0 && "drawer-tab--held-critical",
      )}
      role="button"
      tabIndex={0}
      // Greyed, the tab no longer says why by colour: the label does.
      aria-label={link
        ? `${link}; ${open} open ${f.plural(open, "alert")}; open the drawer`
        : open ? `${open} open ${f.plural(open, "alert")}; open the drawer` : "Open the drawer"}
      {...handlers}
    >
      {/* Placed along a line that turns with the tab: a column standing, a row lying. */}
      <span className="drawer-tab__item drawer-tab__dot" style={slot(open ? -1 : -0.5)} aria-hidden />
      {/* The count rolls to each new value, so a new alert is seen arriving. */}
      {open ? <span className="drawer-tab__item drawer-tab__count" style={slot(0)}><RollingNumber value={open} decimals={0} /></span> : null}
      <span className="drawer-tab__item drawer-tab__grip" style={slot(open ? 1 : 0.5)} aria-hidden>
        <span className="drawer-tab__bar drawer-tab__bar--a" />
        <span className="drawer-tab__bar drawer-tab__bar--b" />
      </span>
      {/* In the island, the notch hides the middle: the mark on its left, the state and the PnL on its right. */}
      {island ? (
        <>
          <span className="drawer-tab__ear drawer-tab__ear--left" aria-hidden>
            <svg className="drawer-tab__logo" viewBox={GLYPH_VIEWBOX} fill="currentColor"><path fillRule="evenodd" clipRule="evenodd" d={GLYPH_PATH} /></svg>
          </span>
          <span className="drawer-tab__ear drawer-tab__ear--right" aria-hidden>
            <span className="drawer-tab__state">
              <span className="drawer-tab__dot" />
              {open ? <RollingNumber className="drawer-tab__count" value={open} decimals={0} /> : null}
            </span>
            {pnl != null ? <RollingNumber className="drawer-tab__pnl" value={pnl} decimals={0} signed /> : null}
          </span>
        </>
      ) : null}
    </div>
  );
}

// ---------- open ----------

function Actions({ pinned, onPin, onFold, withOpen }: { pinned: boolean; onPin: () => void; onFold: () => void; withOpen: boolean }) {
  return (
    <span className="drawer__actions">
      <IconButton size="sm" variant="ghost" icon="pin" label={pinned ? "Unpin: fold when monte loses focus" : "Pin open"} aria-pressed={pinned} className={cx(pinned && "is-on")} onClick={onPin} />
      {withOpen ? <IconButton size="sm" variant="ghost" icon="popout" label="Open monte" shortcut="ctrl+alt+m" onClick={() => openInMonte()} /> : null}
      <IconButton size="sm" variant="ghost" icon="minus" label={withOpen ? "Fold to the edge" : "Fold into the notch"} onClick={onFold} />
      <IconButton size="sm" variant="ghost" icon="close" label="Close the drawer" onClick={() => toggleDrawer()} />
    </span>
  );
}

/**
 * Opened from the notch, the strip beside it is used: the mark stays where
 * it was on the island and opens monte, and the actions sit on the right.
 */
function NotchBar({ pinned, onPin, onFold }: { pinned: boolean; onPin: () => void; onFold: () => void }) {
  return (
    <div className="drawer__notchbar">
      <button type="button" className="drawer__logo" aria-label="Open monte" data-tip="Open monte" data-kbd="ctrl+alt+m" onClick={() => openInMonte()}>
        <svg viewBox={GLYPH_VIEWBOX} fill="currentColor" aria-hidden><path fillRule="evenodd" clipRule="evenodd" d={GLYPH_PATH} /></svg>
      </button>
      <Actions pinned={pinned} onPin={onPin} onFold={onFold} withOpen={false} />
    </div>
  );
}

function Header({ pinned, onPin, onFold, notched }: { pinned: boolean; onPin: () => void; onFold: () => void; notched: boolean }) {
  const t = fleet();
  const totals = Array.from(t.pnl.entries());
  return (
    <header className={cx("drawer__head", `drawer__head--${t.tone}`)}>
      <div className="drawer__head-row">
        <span className="drawer__dot" aria-hidden />
        <span className="drawer__headline">
          <RollingText>{t.link ?? headline(t)}</RollingText>
        </span>
        {notched ? null : <Actions pinned={pinned} onPin={onPin} onFold={onFold} withOpen />}
      </div>
      <div className="drawer__totals">
        {totals.length ? totals.map(([currency, amount]) => <Total key={currency} currency={currency} amount={amount} />) : <span className="subtle">No PnL yet</span>}
        {/* The total leaves out strategies gone offline: say so, or it reads as the whole fleet. */}
        {totals.length && t.offline ? <span className="drawer__excluded">excl. {t.offline} offline</span> : null}
        <span className="drawer__count">{state.strategies.size} strategies</span>
      </div>
    </header>
  );
}

function headline({ critical, warnings, offline, stale }: { critical: number; warnings: number; offline: number; stale: number }): string {
  const parts = [
    critical ? `${critical} critical` : "",
    warnings ? `${warnings} ${f.plural(warnings, "warning")}` : "",
    offline ? `${offline} offline` : "",
    stale ? `${stale} stale` : "",
  ].filter(Boolean);
  return parts.length ? parts.join(" · ") : "All clear";
}

function Total({ currency, amount }: { currency: string; amount: number }) {
  return (
    <span className="drawer__total">
      <RollingNumber className="drawer__total-value" value={amount} signed />
      <span className="drawer__total-unit">{currency || "PnL"}</span>
    </span>
  );
}

/**
 * Drawdown against the shutdown limit: the fill updates
 * immediately and its colour warms continuously towards each limit.
 */
function Gauge({ strategy }: { strategy: Strategy }) {
  const gauge = drawdownGauge(strategy);
  if (!gauge) return <span className="subtle">—</span>;
  const share = gauge.share == null ? null : clamp01(gauge.share);
  return (
    <span
      className="drawer-gauge"
      role="meter"
      aria-label={gauge.label}
      aria-valuemin={0}
      aria-valuemax={1}
      aria-valuenow={share ?? undefined}
      aria-valuetext={gauge.label}
      style={{ ["--gauge-share" as string]: share ?? 0, ["--gauge-ink" as string]: riskInk(share, gauge.reduce, "var(--color-text-subtle)") }}
    >
      <span className="drawer-gauge__fill" />
      {gauge.reduce != null ? <span className="drawer-gauge__tick" style={{ left: `${clamp01(gauge.reduce) * 100}%` }} /> : null}
    </span>
  );
}

/** Keeps something on screen for `ms` after it is no longer wanted, so it can leave instead of vanishing. */
function useLinger(wanted: boolean, ms: number): boolean {
  const [shown, setShown] = useState(wanted);
  useEffect(() => {
    if (wanted) {
      setShown(true);
      return;
    }
    // The fold is a CSS transition: only the person's setting turns it off.
    const still = prefersReducedMotion();
    const timer = window.setTimeout(() => setShown(false), still ? 0 : ms);
    return () => window.clearTimeout(timer);
  }, [wanted, ms]);
  return wanted || shown;
}

function Detail({ strategy }: { strategy: Strategy }) {
  const id = strategy.strategy_id;
  const alerts = state.alertsByStrategy.get(id) ?? [];
  const tele = telemetry(strategy, dataNow());
  const positions = (strategy.positions ?? []).filter(p => f.finite(p.position) != null);
  const currency = quoteOf(tradedInstruments(strategy));
  // Short values in a grid of three: what drawdown is, its two limits, then the rest.
  const stats: [string, string][] = [
    ["Drawdown", f.fixed(strategy.drawdown, 2)],
    ["Reduce at", f.limit(strategy.drawdown_reduce)],
    ["Stop at", f.limit(strategy.drawdown_shutdown)],
    ["High water", f.fixed(strategy.high_water_mark, 2)],
    ["Fills", f.compact(strategy.fills, 0)],
    ["Volume", f.money(strategy.fill_volume_quote, currency)],
  ];
  return (
    <div className="drawer-detail">
      {/* What needs a look first: each alert marked by its own icon, as the rows are. */}
      {alerts.length ? (
        <ul className="drawer-detail__alerts">
          {alerts.map(alert => (
            <li key={alert.key} className={cx("drawer-alert", `drawer-alert--${alert.severity}`, alert.acked && "is-acked")}>
              <Icon name={alert.severity === "critical" ? "critical" : "alert"} size={14} className="drawer-alert__icon" />
              <span className="drawer-alert__text">
                <strong>{alert.title}</strong>
                {alert.detail ? <span>{alert.detail}</span> : null}
              </span>
              <IconButton
                size="sm"
                variant="ghost"
                icon={alert.acked ? "undo" : "check"}
                label={alert.acked ? "Count this alert again" : "Acknowledge"}
                onClick={() => setAcked(alert, !alert.acked)}
              />
            </li>
          ))}
        </ul>
      ) : null}
      <dl className="drawer-detail__stats">
        {stats.map(([label, value]) => (
          <div key={label}><dt>{label}</dt><dd>{value}</dd></div>
        ))}
      </dl>
      {positions.length ? (
        <ul className="drawer-detail__positions" aria-label="Positions">
          {positions.map(p => (
            <li key={p.instrument}>
              <MarketName instrument={p.instrument} size="sm" showKind={false} />
              <span className="drawer-detail__position">{f.compact(p.position)} {parseMarket(p.instrument).base}</span>
            </li>
          ))}
        </ul>
      ) : null}
      <div className="drawer-detail__foot">
        <span>{tele.ageMs == null ? "No update yet" : `Updated ${f.age(tele.ageMs)}`}</span>
        <Button size="sm" variant="ghost" icon="popout" onClick={() => openInMonte(id)}>Open in monte</Button>
      </div>
    </div>
  );
}

function Row({ strategy, open, index, onToggle }: { strategy: Strategy; open: boolean; index: number; onToggle: () => void }) {
  const id = strategy.strategy_id;
  const pnl = f.finite(strategy.pnl);
  // The details stay while they close, so they fold away instead of vanishing.
  const details = useLinger(open, 360);
  const alert = (state.alertsByStrategy.get(id) ?? []).find(item => !item.acked);
  const mode = strategy.mode && strategy.mode !== "Normal" ? strategy.mode : null;
  const series = (state.samples.get(id) ?? []).map(sample => sample.pnl);
  // Said in the row whatever its alerts: an acknowledged alert must not make a silent strategy look healthy.
  const tele = telemetry(strategy, dataNow());
  const quiet = tele.state === "online" ? null : tele.ageMs == null ? "No status yet" : `${tele.label} · ${f.duration(tele.ageMs)}`;
  return (
    <li className={cx("drawer-row", open && "is-open", alert && `drawer-row--${alert.severity}`)} data-key={id} style={{ ["--i" as string]: index }}>
      <button type="button" className="drawer-row__main" aria-expanded={open} onClick={onToggle}>
        <SeverityDot severity={severityOf(id)} />
        <span className="drawer-row__name">
          <Name className="drawer-row__title">{f.strategyName(id)}</Name>
          {mode || alert || quiet ? (
            <span className="drawer-row__sub">
              {quiet ? <span className="drawer-row__quiet">{quiet}</span> : null}
              {mode ? <RollingText className={cx("drawer-row__mode", isStopped(mode) && "is-stopped")}>{f.modeLabel(mode)}</RollingText> : null}
              {alert ? <span className="drawer-row__alert">{alert.title}</span> : null}
            </span>
          ) : null}
        </span>
        <span className="drawer-row__spark"><Sparkline values={series} width={64} height={22} /></span>
        <span className="drawer-row__figures">
          <RollingNumber className="drawer-row__pnl" value={pnl} signed />
          <Gauge strategy={strategy} />
        </span>
      </button>
      {/* Grows to its content's height and back: what is below slides instead of jumping. */}
      <div className="drawer-row__more" data-open={open}>
        <div className="drawer-row__more-inner">{details ? <Detail strategy={strategy} /> : null}</div>
      </div>
    </li>
  );
}

/**
 * When the fleet is re-sorted (a strategy gets worse or better), each row
 * slides from where it was to where it now is instead of jumping there.
 */
function useReorderGlide(list: { current: HTMLElement | null }, order: string) {
  const tops = useRef(new Map<string, number>());
  useLayoutEffect(() => {
    const el = list.current;
    if (!el) return;
    const rows = [...el.querySelectorAll<HTMLElement>(":scope > [data-key]")];
    const before = tops.current;
    const after = new Map<string, number>();
    for (const row of rows) after.set(row.dataset.key as string, row.offsetTop);
    if (before.size && !reducedMotion()) {
      for (const row of rows) {
        const was = before.get(row.dataset.key as string);
        const now = after.get(row.dataset.key as string) as number;
        if (was == null || was === now) continue;
        row.animate([{ transform: `translateY(${was - now}px)` }, { transform: "none" }], { duration: 420, easing: "cubic-bezier(0.32, 0.72, 0, 1)" });
      }
    }
    tops.current = after;
  }, [list, order]);
}

/** Reports the element's height as it changes, so the window can follow its content. */
function useFit(ref: { current: HTMLElement | null }, onFit: (height: number) => void) {
  const report = useRef(onFit);
  report.current = onFit;
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    report.current(el.getBoundingClientRect().height);
    if (typeof ResizeObserver !== "function") return;
    const observer = new ResizeObserver(([entry]) => report.current(entry.borderBoxSize?.[0]?.blockSize ?? entry.contentRect.height));
    observer.observe(el);
    return () => observer.disconnect();
  }, [ref]);
}

function Panel({ pinned, onPin, onFold, onFit, notched }: { pinned: boolean; onPin: () => void; onFold: () => void; onFit: (height: number) => void; notched: boolean }) {
  const [chosen, setChosen] = useState<string | null>(null);
  const strategies = ordered();
  const list = useRef<HTMLUListElement>(null);
  const root = useRef<HTMLDivElement>(null);
  useReorderGlide(list, strategies.map(s => s.strategy_id).join("|"));
  useFit(root, onFit);
  return (
    <div className="drawer-panel" ref={root}>
      {notched ? <NotchBar pinned={pinned} onPin={onPin} onFold={onFold} /> : null}
      <Header pinned={pinned} onPin={onPin} onFold={onFold} notched={notched} />
      <ul className="drawer__list" ref={list}>
        {strategies.map((strategy, index) => (
          <Row
            key={strategy.strategy_id}
            index={index}
            strategy={strategy}
            open={chosen === strategy.strategy_id}
            onToggle={() => setChosen(current => (current === strategy.strategy_id ? null : strategy.strategy_id))}
          />
        ))}
        {strategies.length === 0 ? <EmptyState as="li" size="sm" title="No strategy reporting yet" /> : null}
      </ul>
    </div>
  );
}

export function DrawerPage() {
  useTopics("strategies", "alerts", "status", "tick");
  const drawer = useDrawer();
  const notched = drawer.dock === "notch";
  useShape(drawer.island, drawer.expanded, notched);
  const t = fleet();
  // One currency in the island's ear: the first, as the header lists them.
  const pnl = t.pnl.size ? Array.from(t.pnl.values())[0] : null;
  return (
    <div
      // The notch is black whatever the theme: in it, the drawer is too.
      data-theme={notched ? "dark" : undefined}
      className={cx(
        "drawer",
        notched && "drawer--notch",
        `drawer--${drawer.edge}`,
        drawer.expanded ? "drawer--open" : "drawer--folded",
        drawer.folding && "drawer--folding",
        drawer.anchored && "drawer--anchored",
        !drawer.ready && "drawer--waiting",
      )}
      style={{
        ["--panel-w" as string]: `${drawer.panel.w}px`,
        ["--panel-h" as string]: `${drawer.panel.h}px`,
        ["--notch-h" as string]: `${drawer.notchHeight}px`,
        ["--island-w" as string]: `${drawer.island?.w ?? 0}px`,
      }}
    >
      {/* The window is transparent: this is the drawer's shape, a tab, an island or a panel. */}
      <div className="drawer__shape">
        {drawer.expanded
          ? <Panel pinned={drawer.pinned} onPin={() => drawer.setPinned(!drawer.pinned)} onFold={drawer.fold} onFit={drawer.fit} notched={notched} />
          : <Tab edge={drawer.edge} tone={t.tone} open={t.open} critical={t.critical} link={t.link} pnl={pnl} island={!!drawer.island} dragging={drawer.dragging} handlers={drawer.tab} />}
      </div>
    </div>
  );
}
