// A strategy's run in one line of figures: what it made, what it traded and
// paid for it, how much it had to send, whether its fills are good, what it
// holds and how far it is from its limits.

import { useState, type ReactNode } from "react";
import { IconButton, Meter, Popover, cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { drawdownLevel, feesPaid, netMarkouts } from "../../lib/health.ts";
import { onlyPosition, tradedInstruments } from "../../lib/store.ts";
import { parseMarket, quoteOf } from "../../lib/market.ts";
import { statusAsOf } from "../strategies/bits.tsx";
import type { Strategy } from "../../lib/types.ts";
import { LimitsForm } from "./LimitsForm.tsx";
import { canControl } from "./ModeControl.tsx";
import "./stats.css";

interface Figure {
  key: string;
  label: string;
  /** What the figure counts and how, in its tip. */
  info?: string;
  value: ReactNode;
  tone?: string;
  sub: ReactNode;
}

const toneClass = (tone = "") => (tone === "warning" ? "warning-text" : tone === "critical" ? "critical-text" : tone);
const count = (value: unknown) => {
  const n = f.finite(value);
  return n == null ? "—" : n >= 10_000 ? f.compact(n) : n.toLocaleString("en-US");
};

function figures(strategy: Strategy): Figure[] {
  const quote = quoteOf(tradedInstruments(strategy));
  const pnl = f.finite(strategy.pnl);
  const volume = f.finite(strategy.fill_volume_quote);
  const fees = feesPaid(strategy);
  const fills = f.finite(strategy.fills);
  const submits = f.finite(strategy.submit_actions_sent);
  const cancels = f.finite(strategy.cancel_actions_sent);
  const mo = netMarkouts(strategy).get(16) ?? null;
  const positions = strategy.positions ?? [];
  const position = onlyPosition(strategy);
  const bps = (part: number | null) => (part != null && volume ? `${f.signed((part / volume) * 1e4, 2)} bps` : "No volume yet");
  return [
    {
      key: "pnl", label: "PnL", tone: f.tone(pnl),
      info: `Net of fees, in ${quote || "quote currency"}, marked to the strategy's PnL mark. Under it, over the volume traded.`,
      value: <>{f.signed(pnl, 2)}{pnl != null && quote ? <span className="stats-strip__unit">{quote}</span> : null}</>,
      sub: strategy.pnl_mark_valid === false ? "PnL mark invalid" : bps(pnl),
    },
    { key: "volume", label: "Volume", info: "Quote amount filled this run", value: volume == null ? "—" : f.compact(volume), sub: fills == null ? "—" : `${count(fills)} ${f.plural(fills, "fill")}` },
    { key: "fees", label: "Fees paid", info: "Fees on this run's fills, already taken out of PnL. Under it, over the volume traded.", value: f.fixed(fees, 2), sub: fees != null && volume ? `${f.fixed((fees / volume) * 1e4, 2)} bps` : "No volume yet" },
    {
      key: "sent", label: "Submits / cancels", info: "Order actions sent this run",
      value: <>{count(submits)}<span className="stats-strip__of"> / {count(cancels)}</span></>,
      sub: submits && fills != null ? `${f.percent(fills / submits, 1)} filled` : "None sent",
    },
    {
      key: "mo16", label: "Markout 16s", tone: f.tone(mo),
      info: "PnL of this run's fills 16 s after each one, net of fees. Marked to the strategy's PnL mark: use it to watch this run, not to compare strategies.",
      value: f.signed(mo, 2), sub: mo == null ? "No fills yet" : bps(mo),
    },
    {
      key: "position", label: "Position", info: positions.map(p => `${p.instrument}: ${p.position}`).join("\n") || undefined,
      value: position != null
        ? <>{f.compact(position)}<span className="stats-strip__unit">{parseMarket(positions[0].instrument).base}</span></>
        : positions.length ? `${positions.length} instruments` : "—",
      sub: positions.length === 1 ? `Started at ${f.compact(positions[0].starting_position)}` : positions.length ? "Each in its book" : "No positions",
    },
  ];
}

/** Drawdown against its limits, with the limits themselves one press away. */
function Drawdown({ strategy, asOf }: { strategy: Strategy; asOf: string | null }) {
  const [open, setOpen] = useState(false);
  const drawdown = f.finite(strategy.drawdown);
  const reduce = f.finite(strategy.drawdown_reduce);
  const shutdown = f.finite(strategy.drawdown_shutdown);
  const level = drawdownLevel(strategy);
  const tone = level === "ok" ? "" as const : level;
  return (
    <div className="stats-strip__item stats-strip__item--wide">
      <dt data-tip={"Distance below the high water mark. Reduce mode starts at the first limit, shutdown at the second."} tabIndex={0}>Drawdown</dt>
      <dd className="stats-strip__gauge">
        <span className={toneClass(tone)}>
          {drawdown == null ? "—" : f.fixed(Math.max(0, drawdown), 2)}
          <span className="stats-strip__of"> {shutdown ? `/ ${f.limit(shutdown)}` : ""}</span>
        </span>
        <Meter
          value={shutdown && drawdown != null ? Math.max(0, drawdown) / shutdown : null}
          mark={shutdown && reduce ? reduce / shutdown : null}
          tone={tone}
          label={`Drawdown ${drawdown == null ? "unknown" : f.fixed(drawdown, 2)}; shutdown ${f.limit(shutdown)}; reduce ${f.limit(reduce)}`}
        />
      </dd>
      <span className="stats-strip__sub">{asOf ?? (drawdown == null ? "PnL mark invalid" : `Reduce ${f.limit(reduce)} · Stop ${f.limit(shutdown)}`)}</span>
      {canControl() ? (
        <div className="stats-strip__edit">
          <Popover
            open={open}
            onClose={() => setOpen(false)}
            align="end"
            label="Drawdown limits"
            trigger={<IconButton size="sm" variant="ghost" icon="sliders" label="Change the drawdown limits" aria-expanded={open} onClick={() => setOpen(!open)} />}
          >
            <div className="limits-pop"><h3>Drawdown limits</h3><LimitsForm strategy={strategy} /></div>
          </Popover>
        </div>
      ) : null}
    </div>
  );
}

export function StatsStrip({ strategy }: { strategy: Strategy }) {
  // Gone quiet: the last figures stay, muted, each saying when they are from.
  const asOf = statusAsOf(strategy);
  return (
    <dl className={cx("stats-strip", asOf && "stats-strip--stale")} aria-label="Key figures">
      {figures(strategy).map(item => (
        // Focusable when it has more to say than shows: the keyboard reaches its tip too.
        <div key={item.key} className="stats-strip__item" data-tip={item.info} tabIndex={item.info ? 0 : undefined}>
          <dt>{item.label}</dt>
          <dd className={toneClass(item.tone)}>{item.value}</dd>
          <span className="stats-strip__sub">{asOf ?? item.sub}</span>
        </div>
      ))}
      <Drawdown strategy={strategy} asOf={asOf ?? null} />
    </dl>
  );
}
