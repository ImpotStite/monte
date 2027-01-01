// The fleet's money at a glance: what it has made, how that moved over the
// range, and what it cost to make it. Amounts are only ever added up within
// one quote currency; with several, one is on show and the others a click away.

import { useMemo, useState, type ReactNode } from "react";
import { Card, RollingNumber, Segmented, TimeChart, cx, usePaced, type Series } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { feesPaid, telemetry } from "../../lib/health.ts";
import { pnlPoints, rangeStart, sumRuns } from "../../lib/fleetHistory.ts";
import { dataNow, now, setPref, state, tradedInstruments, useTopics } from "../../lib/store.ts";
import { quoteOf } from "../../lib/market.ts";
import type { Strategy } from "../../lib/types.ts";
import { RANGES } from "../strategy/ranges.ts";
import "./fleet.css";

interface Money { strategies: Strategy[]; pnl: number | null; volume: number; fees: number; fills: number }

/** The strategies reporting now, by the currency they quote in. */
function byCurrency(): { totals: Map<string, Money>; offline: number } {
  const totals = new Map<string, Money>();
  const at = dataNow();
  let offline = 0;
  for (const s of state.strategies.values()) {
    // The backend keeps a strategy that stopped reporting: its last numbers
    // are history, not part of the fleet now.
    if (telemetry(s, at).state === "offline") {
      offline += 1;
      continue;
    }
    const currency = quoteOf(tradedInstruments(s));
    const entry = totals.get(currency) ?? { strategies: [], pnl: null, volume: 0, fees: 0, fills: 0 };
    const pnl = f.finite(s.pnl);
    entry.strategies.push(s);
    if (pnl != null) entry.pnl = (entry.pnl ?? 0) + pnl;
    entry.volume += f.finite(s.fill_volume_quote) ?? 0;
    entry.fees += feesPaid(s) ?? 0;
    entry.fills += f.finite(s.fills) ?? 0;
    totals.set(currency, entry);
  }
  return { totals, offline };
}

/** "the last hour", "the last 42m" when the runs are younger than the range, "this run" for all of it. */
function rangeText(range: number, from: number, to: number): string {
  if (!range) return "since the oldest run began";
  if (to - from < range * 0.98) return `in the last ${f.duration(to - from)}`;
  return range === 3_600_000 ? "in the last hour" : `in the last ${f.duration(range)}`;
}

function Fact({ label, info, children }: { label: string; info?: string; children: ReactNode }) {
  return (
    <div className="fleet__fact">
      <dt>{info ? <span className="ds-term" data-tip={info} tabIndex={0}>{label}</span> : label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

/** The least time between two values of the large figure. */
const FIGURE_MS = 1000;

/** As `f.signed` writes it, the digits rolling to each new value. The sign does not roll: it is the console's own minus. */
function Figure({ value }: { value: number }) {
  const cents = Math.round(value * 100) / 100;
  return <span>{cents > 0 ? "+" : cents < 0 ? "−" : ""}<RollingNumber value={Math.abs(cents)} /></span>;
}

export function FleetCard() {
  useTopics("strategies", "history", "tick", "prefs", "status");
  const { totals, offline } = byCurrency();
  // The currency most strategies quote in leads, until another is chosen.
  const currencies = Array.from(totals.keys()).sort((a, b) => totals.get(b)!.strategies.length - totals.get(a)!.strategies.length || a.localeCompare(b));
  const [chosen, setChosen] = useState<string | null>(null);
  const currency = chosen != null && totals.has(chosen) ? chosen : currencies[0];
  const money = currency == null ? undefined : totals.get(currency);
  const range = state.prefs.chartRange;

  const runs = (money?.strategies ?? [])
    .filter(s => f.finite(s.pnl) != null)
    .map(s => pnlPoints(state.history.get(s.strategy_id)?.points ?? []));
  // Until every run's history is here the sum would leave some out.
  const loading = runs.some(run => !run.length);
  const to = now();
  const from = loading ? null : rangeStart(runs, to, range);
  // The chart ends at it and the facts divide by it, so all of them keep its pace.
  const pnl = usePaced(money?.pnl ?? null, FIGURE_MS, currency);
  const points = from == null || pnl == null ? [] : sumRuns(runs, from, to);
  // The histories are a few seconds old; the line ends at the figure beside it.
  if (points.length) points[points.length - 1] = { t: to, v: pnl! };
  const change = points.length ? pnl! - points[0].v : null;

  // Zero belongs in the picture when it is near what is drawn. Far from it,
  // it would flatten the hour's moves into a line along the edge.
  const low = Math.min(...points.map(p => p.v));
  const high = Math.max(...points.map(p => p.v));
  const nearZero = low <= 0 && high >= 0 || Math.min(Math.abs(low), Math.abs(high)) <= (high - low) * 0.5;
  const series = useMemo<Series[]>(() => [{
    key: "pnl", label: "Net PnL", tag: true, points,
    signed: nearZero, color: (pnl ?? 0) < 0 ? "var(--color-neg)" : "var(--color-pos)",
  }], [points, nearZero, pnl]);

  const reporting = state.strategies.size - offline;
  return (
    <Card flush className="fleet" aria-label="Fleet">
      <div className="fleet__figures">
        <div className="fleet__lead">
          <div className="fleet__label">
            <span className="ds-term" tabIndex={0} data-tip="Each reporting strategy's PnL this run, net of fees, added up within one quote currency">Net PnL</span>
          </div>
          <div className="fleet__pnl">
            {pnl == null ? "—" : <Figure key={currency} value={pnl} />}
            {pnl != null && currency ? <span className="fleet__unit">{currency}</span> : null}
          </div>
          <div className="fleet__change">
            {change != null && from != null
              ? <><b className={f.tone(change)}>{f.signed(change, 2)}</b> {rangeText(range, from, to)}</>
              : money ? "Reading each run's history" : state.connection.state === "live" ? "No strategy is reporting" : "Waiting for the backend"}
          </div>
        </div>
        <dl className="fleet__facts">
          <Fact label="Volume" info="Quote amount filled this run">{money ? f.compact(money.volume) : "—"}</Fact>
          <Fact label="Fees" info="Paid on fills this run, already taken off the PnL">{money ? f.fixed(money.fees, 2) : "—"}</Fact>
          <Fact label="Fills">{money ? money.fills.toLocaleString("en-US") : "—"}</Fact>
          <Fact label="PnL / volume" info="Net PnL for each unit of volume, in basis points">{money && pnl != null && money.volume > 0 ? `${f.signed((pnl / money.volume) * 1e4, 2)} bps` : "—"}</Fact>
        </dl>
      </div>
      <div className="fleet__chart">
        <div className="fleet__bar">
          {currencies.length > 1 ? (
            <Segmented
              label="Quote currency"
              value={currency}
              onChange={setChosen}
              options={currencies.map(c => {
                const amount = totals.get(c)!.pnl;
                return { value: c, label: <>{c || "Other"} <span className={cx("fleet__other", f.tone(amount))}>{f.signed(amount, 2)}</span></> };
              })}
            />
          ) : (
            <span className="fleet__reporting">{state.strategies.size ? offline ? `${reporting} of ${state.strategies.size} strategies reporting` : `${reporting} ${f.plural(reporting, "strategy", "strategies")} reporting` : ""}</span>
          )}
          <Segmented label="Time range" value={range} onChange={value => setPref("chartRange", value)} options={RANGES} />
        </div>
        <TimeChart
          label={`Net PnL of the fleet${currency ? ` in ${currency}` : ""}`}
          height={196}
          format={v => f.signed(v, 2)}
          baseline={nearZero ? 0 : undefined}
          compact
          series={series}
          empty={money && loading ? "Reading each run's history…" : "PnL is drawn here as strategies report"}
        />
      </div>
    </Card>
  );
}
