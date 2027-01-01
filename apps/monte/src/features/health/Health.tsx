// Health at a glance: the last hour of each strategy and of the connection,
// minute by minute, and every market data feed the strategies read.

import { useState } from "react";
import { Button, Icon, Popover, StatusDot, Tag, UptimeAxis, UptimeBar, cx, type UptimeSegment, EmptyState, List, ListItem, SectionLabel } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { backendLabel } from "../../lib/api.ts";
import { BACKEND_KEY, HEALTH_MINUTES, MINUTE_MS, healthStrip, healthyShare, minuteOf, type Mark } from "../../lib/healthHistory.ts";
import { feedProblems, feedUnseeded } from "../../lib/health.ts";
import { parseMarket, venueName } from "../../lib/market.ts";
import { botAgeMs, severityOf, state, useTopics, waitingForStrategies } from "../../lib/store.ts";
import type { Feed, Severity } from "../../lib/types.ts";
import { navigate } from "../../app/router.ts";
import { sortedStrategies } from "../strategies/model.tsx";
import { SEVERITY_LABEL } from "../strategies/bits.tsx";
import { MarketLogo } from "../assets/MarketIdentity.tsx";
import { addPanels } from "../markets/panels.ts";
import "./health.css";

const MARK_LABEL: Record<Mark, string> = { ok: "Healthy", warning: "Warning", critical: "Critical", none: "No data" };

function segments(marks: Mark[], nowMs: number): UptimeSegment[] {
  const first = minuteOf(nowMs) - marks.length + 1;
  return marks.map((tone, i) => ({ tone, tip: `${f.clock((first + i) * MINUTE_MS, false)} · ${MARK_LABEL[tone]}` }));
}

function summary(marks: Mark[]): string {
  const share = healthyShare(marks);
  if (share == null) return "Nothing recorded yet";
  const minutes = marks.filter(mark => mark !== "none").length;
  return `${Math.round(share * 100)}% healthy over the ${minutes} min recorded`;
}

/** One row's last hour: a strategy's, or with `key` BACKEND_KEY the connection's. */
export function HealthStrip({ id, title }: { id: string; title: string }) {
  useTopics("tick");
  const nowMs = Date.now();
  const marks = healthStrip(id, nowMs);
  const current: Severity | null = id === BACKEND_KEY
    ? ({ live: "ok", degraded: "warning", down: "critical" } as const)[state.connection.state as "live"] ?? null
    : severityOf(id);
  return (
    <UptimeBar
      title={<span data-tip={`${title}\n${summary(marks)}`}>{title}</span>}
      status={current ? <><StatusDot tone={current === "ok" ? "neutral" : current} />{SEVERITY_LABEL[current] ?? MARK_LABEL[current]}</> : null}
      segments={segments(marks, nowMs)}
      label={`${title}, last ${HEALTH_MINUTES} minutes: ${summary(marks)}`}
    />
  );
}

interface FeedEntry { key: string; feed: Feed; problems: string[]; unseeded: boolean; ageMs: number | null; users: string[] }

/** Every feed the strategies read, once each: problems first. */
function feeds(): FeedEntry[] {
  const out = new Map<string, FeedEntry>();
  for (const strategy of state.strategies.values()) {
    for (const feed of strategy.feeds ?? []) {
      const key = `${feed.instrument}|${feed.channel ?? ""}`;
      const ageMs = botAgeMs(strategy, feed.received_ts_ns);
      const entry = out.get(key);
      const name = f.strategyName(strategy.strategy_id);
      if (!entry) {
        out.set(key, { key, feed, problems: feedProblems(feed), unseeded: feedUnseeded(feed), ageMs, users: [name] });
        continue;
      }
      entry.users.push(name);
      for (const problem of feedProblems(feed)) if (!entry.problems.includes(problem)) entry.problems.push(problem);
      if (ageMs != null && (entry.ageMs == null || ageMs < entry.ageMs)) entry.ageMs = ageMs;
    }
  }
  return Array.from(out.values()).sort((a, b) =>
    Number(b.problems.length > 0) - Number(a.problems.length > 0) || a.feed.instrument.localeCompare(b.feed.instrument));
}

const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** A connection or feed: its tile, a title with its tags, where it is, how it is and an action. */
function Item({ tile, title, tags, detail, status, action }: {
  tile: React.ReactNode;
  title: React.ReactNode;
  tags?: React.ReactNode;
  detail: React.ReactNode;
  status: React.ReactNode;
  action?: React.ReactNode;
}) {
  return <ListItem leading={tile} title={title} addon={tags} detail={detail} meta={status} action={action} />;
}

function Connections({ onLeave }: { onLeave: () => void }) {
  useTopics("strategies", "status", "tick");
  const { connection } = state;
  const list = feeds();
  const since = connection.lastEventMs ? Date.now() - connection.lastEventMs : null;
  const tone = connection.state === "live" ? "ok" : connection.state === "degraded" ? "warning" : connection.state === "connecting" ? "accent" : "critical";
  return (
    <List bordered label="Connections">
      <Item
        tile={<Icon name="pulse" size={16} />}
        title="Backend"
        tags={<Tag className="health-item__tag">This console</Tag>}
        detail={<span className="health-item__mono">{backendLabel}</span>}
        status={<><StatusDot tone={tone === "ok" ? "neutral" : tone} /><span className={cx(tone !== "ok" && "health-item__problem")}>{connection.state === "live" ? `Last event ${f.age(since)}` : connection.message || capital(connection.state)}</span></>}
      />
      {waitingForStrategies() ? <EmptyState as="li" size="inline" title="The backend is connected but has sent no strategies. Check the backend in Overview." /> : null}
      {list.map(entry => {
        const market = parseMarket(entry.feed.instrument);
        const bad = entry.problems.length > 0 && !entry.unseeded;
        return (
          <Item
            key={entry.key}
            tile={<MarketLogo instrument={entry.feed.instrument} size={22} />}
            title={market.pair || entry.feed.instrument}
            tags={entry.problems.map(problem => (
              <Tag key={problem} tone={entry.unseeded ? "neutral" : "warning"} className="health-item__tag">{capital(problem)}</Tag>
            ))}
            detail={<>
              {market.venue ? venueName(market.venue) : "Feed"}
              {entry.feed.channel && entry.feed.channel !== "default" ? <> · {entry.feed.channel}</> : null}
              {entry.feed.feed_id ? <> · <span className="health-item__mono">{entry.feed.feed_id}</span></> : null}
            </>}
            status={<>
              <StatusDot tone={bad ? "critical" : "neutral"} />
              <span className={cx(bad && "health-item__problem")}>
                {entry.unseeded ? "Waiting for its first snapshot" : entry.ageMs == null ? "No tick yet" : `Last tick ${f.age(entry.ageMs)}`}
              </span>
              <span className="health-item__users" data-tip={entry.users.join("\n")}>· {entry.users.length === 1 ? entry.users[0] : `${entry.users.length} strategies`}</span>
            </>}
            action={<Button size="sm" variant="ghost" onClick={() => { addPanels([entry.feed.instrument]); navigate({ page: "markets" }); onLeave(); }}>Open book</Button>}
          />
        );
      })}
      {list.length === 0 ? <EmptyState as="li" size="inline" className="health__none" title="No feeds reported yet" /> : null}
    </List>
  );
}

export function HealthPanel({ onLeave = () => {} }: { onLeave?: () => void }) {
  useTopics("strategies", "alerts");
  return (
    <div className="health">
      <section className="health__section" aria-label="Last hour">
        <SectionLabel as="h2" className="health__heading">Last hour</SectionLabel>
        <div className="health__strips">
          <HealthStrip id={BACKEND_KEY} title="Backend" />
          {sortedStrategies(null).map(s => <HealthStrip key={s.strategy_id} id={s.strategy_id} title={f.strategyName(s.strategy_id)} />)}
          <UptimeAxis start={`${HEALTH_MINUTES} min ago`} end="Now" />
        </div>
      </section>
      <section className="health__section" aria-label="Connections and feeds">
        <SectionLabel as="h2" className="health__heading">Connections and feeds</SectionLabel>
        <Connections onLeave={onLeave} />
      </section>
    </div>
  );
}

/**
 * The connection's pill in the top bar, always there: a quiet dot while live,
 * its state when not. It opens the health panel.
 */
export function HealthButton() {
  useTopics("status", "tick", "strategies");
  const [open, setOpen] = useState(false);
  const { connection } = state;
  const live = connection.state === "live";
  const badFeeds = feeds().filter(e => e.problems.length > 0 && !e.unseeded).length;
  const states: Record<string, string> = { degraded: "Degraded", down: "Disconnected", connecting: "Connecting" };
  const waiting = waitingForStrategies();
  const label = !live ? states[connection.state] ?? connection.state
    : badFeeds ? `${badFeeds} ${f.plural(badFeeds, "feed")}` : waiting ? "No strategies" : "Connected";
  const tone = live ? (badFeeds || waiting ? "warning" : "ok") : connection.state === "connecting" ? "accent" : connection.state === "degraded" ? "warning" : "critical";
  return (
    <Popover
      open={open}
      onClose={() => setOpen(false)}
      label="Health"
      trigger={
        <button
          type="button"
          className={cx("status-pill", "health-button", `status-pill--${connection.state}`, tone === "ok" && "health-button--quiet")}
          onClick={() => setOpen(o => !o)}
          data-tip={open ? undefined : waiting ? "Backend connected. Waiting for strategy reports." : `${connection.message || label}\nBackend: ${backendLabel}`}
          aria-label={`Health: ${label}`}
        >
          <span role="status" aria-live="polite" className="health-button__state">
            <StatusDot tone={tone} pulse={connection.state === "connecting"} />
            <span className="status-pill__text">{label}</span>
          </span>
        </button>
      }
    >
      <HealthPanel onLeave={() => setOpen(false)} />
    </Popover>
  );
}
