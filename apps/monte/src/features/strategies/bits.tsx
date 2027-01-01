// Small pieces that describe a strategy the same way everywhere.

import { routeHref } from "../../app/router.ts";
import { Icon, StatusDot, Tag, type IconName } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { telemetry, modeTone } from "../../lib/health.ts";
import { dataLive, dataNow, executionLabel, state } from "../../lib/store.ts";
import type { Severity, Strategy } from "../../lib/types.ts";
import { MarketStack } from "../assets/MarketIdentity.tsx";
import { parseMarket } from "../../lib/market.ts";
import "./strategies.css";

export const SEVERITY_LABEL: Record<Severity, string> = { critical: "Critical", warning: "Warning", ok: "Healthy" };

export const SEVERITY_ICON = { critical: "critical", warning: "alert", ok: "check" } as const satisfies Record<Severity, IconName>;

/**
 * Severity as a shape as well as a colour (red, amber and green are the
 * hardest to tell apart), and as a word for screen readers.
 */
export function SeverityDot({ severity }: { severity: Severity }) {
  return (
    <span className={`severity-mark severity-mark--${severity}`} data-tip={SEVERITY_LABEL[severity]}>
      <Icon name={SEVERITY_ICON[severity]} size={13} />
      <span className="sr-only">{SEVERITY_LABEL[severity]}</span>
    </span>
  );
}

/** "14:03:07 UTC": when the strategy's last status arrived, or null if none has. */
export function statusClock(strategy: Strategy): string | null {
  const received = f.finite(strategy.received_unix_ms);
  return received != null && received > 0 ? `${f.clock(received)} UTC` : null;
}

/**
 * When the strategy's status is not current, when it is from, so its last
 * figures read as a record rather than as live. Null while it is online.
 */
export function statusAsOf(strategy: Strategy): string | null {
  if (telemetry(strategy, dataNow()).state === "online") return null;
  const at = statusClock(strategy);
  return at ? `As of ${at}` : "No status yet";
}

export function TelemetryLabel({ strategy }: { strategy: Strategy }) {
  // With the feed frozen the console cannot tell how the strategy is: saying
  // Online would be a guess dressed as a reading.
  if (!dataLive()) {
    return (
      <span className="telemetry telemetry--unknown" data-tip={`No feed: the console is not receiving updates. Last status ${statusClock(strategy) ?? "never"}`}>
        <StatusDot tone="neutral" />
        No feed
      </span>
    );
  }
  const tele = telemetry(strategy, dataNow());
  const tone = tele.state === "online" ? "ok" : tele.state === "stale" ? "warning" : tele.state === "offline" ? "critical" : "neutral";
  return (
    <span className={`telemetry telemetry--${tele.state}`} data-tip={`Last status ${tele.ageMs == null ? "never" : f.age(tele.ageMs)}`}>
      <StatusDot tone={tone} />
      {tele.label}
    </span>
  );
}

export function ModeTag({ mode }: { mode: unknown }) {
  const tone = modeTone(mode);
  // Normal is the expected mode: only a departure from it takes a colour.
  return <Tag tone={tone === "ok" ? "neutral" : tone}>{f.modeLabel(mode)}</Tag>;
}

/** The strategy's mode, and the mode it is being switched to while that waits for confirmation. */
export function ModeState({ strategy }: { strategy: Strategy }) {
  const pending = state.pending.get(strategy.strategy_id);
  if (pending?.kind !== "mode") return <>
    <ModeTag mode={strategy.mode} />
    {state.environment === "Mixed" ? <Tag>{executionLabel(strategy.execution_mode)}</Tag> : null}
  </>;
  return (
    <span className="mode-state" data-tip={pending.unknown ? "No reply. Check the strategy status before retrying." : "Accepted. Waiting for the strategy status."}>
      <ModeTag mode={strategy.mode} />
      <Tag tone="accent">→ {f.modeLabel(pending.mode)}…</Tag>
    </span>
  );
}

/**
 * What a strategy's second line says: that it is not reporting, else what its
 * worst open alert is, so its mark is explained where it is read. Null when
 * all is well, and the line names its markets.
 */
export function strategyNote(strategy: Strategy): { text: string; tone: "critical" | "warning" } | null {
  if (!dataLive()) return null;
  const tele = telemetry(strategy, dataNow());
  if (tele.state === "stale" || tele.state === "offline") {
    return { text: `${tele.label}, last status ${f.age(tele.ageMs)}`, tone: tele.state === "offline" ? "critical" : "warning" };
  }
  const worst = (state.alertsByStrategy.get(strategy.strategy_id) ?? []).find(alert => !alert.acked);
  return worst ? { text: worst.title, tone: worst.severity === "critical" ? "critical" : "warning" } : null;
}

export function StrategyTitle({ strategy, markets, link = false }: { strategy: Strategy; markets: string[]; link?: boolean }) {
  const name = f.strategyName(strategy.strategy_id);
  const note = strategyNote(strategy);
  return (
    <span className="strategy-title">
      <MarketStack instruments={markets} />
      <span className="strategy-title__text">
        {link ? (
          // A real link, so it can open in a new tab; a plain click is left to the row.
          <a
            className="strategy-title__name"
            data-tip={name}
            href={routeHref({ page: "strategy", id: strategy.strategy_id })}
            onClick={event => event.stopPropagation()}
          >
            {name}
          </a>
        ) : <span className="strategy-title__name">{name}</span>}
        {note
          ? <span className={`strategy-title__markets strategy-title__note--${note.tone}`}>{note.text}</span>
          : <span className="strategy-title__markets">{markets.map(m => parseMarket(m).pair).join(" · ")}</span>}
      </span>
    </span>
  );
}
