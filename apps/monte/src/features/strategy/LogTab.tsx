import { memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { loadLog } from "../../lib/log.ts";
import { Button, useArrivals, Card, CardHeader, EmptyState, Icon, IconButton, SearchField, Segmented, Skeleton, Switch, cx, useToast } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { txLink } from "../../lib/chains.ts";
import { countsAsError } from "../../lib/health.ts";
import { inWindow, lineMs, type TimeWindow } from "../../lib/logActivity.ts";
import { withoutRepeatedFeeds } from "../../lib/logLine.ts";
import { groupProblems } from "../../lib/problems.ts";
import { setLogFilter, setReadingLog, showLogBurst, state, ui, useTopics, type LogFilter } from "../../lib/store.ts";
import type { LogLine } from "../../lib/types.ts";
import { LogStrip, windowLabel } from "./LogStrip.tsx";
import { LogBones, LogStripBone } from "./StrategySkeleton.tsx";

/** The most lines on screen at once: the latest of those that match. */
const SHOWN = 600;

const FILTERS: { value: LogFilter; label: string; title?: string }[] = [
  { value: "all", label: "All" },
  { value: "errors", label: "Problems", title: "Errors and warnings: feed repairs and dropped log batches are warnings" },
  { value: "fills", label: "Fills" },
  { value: "orders", label: "Orders" },
];

function visible(line: LogLine, filter: LogFilter, query: string) {
  if (filter === "errors" && line.level !== "error" && line.level !== "warn") return false;
  if (filter === "fills" && !/fill/.test(line.kind ?? "")) return false;
  if (filter === "orders" && !/submit|cancel|modify|ack|reject|expired/.test(line.kind ?? "")) return false;
  if (query && !String(line.text ?? "").toLowerCase().includes(query.toLowerCase())) return false;
  return true;
}

/** A line's identity: its id, or when and what it said for a line without one. */
const lineKey = (line: LogLine) => String(line.id ?? `${line.timestamp_ns}|${line.text}`);

const LEVEL_WORD: Record<string, string> = { error: "Error", race: "Race", warn: "Warning" };

const within = (line: LogLine, fromMs: number, toMs: number) => {
  const at = lineMs(line);
  return at >= fromMs && at <= toMs;
};

/**
 * What an alert's burst was made of, over the log it led to: how many errors,
 * and the causes behind them, the most frequent first.
 */
function Burst({ lines, sinceMs, untilMs }: { lines: LogLine[]; sinceMs: number; untilMs: number }) {
  const causes = groupProblems(lines, sinceMs, untilMs).filter(p => p.level === "error").sort((a, b) => b.count - a.count);
  const total = causes.reduce((sum, p) => sum + p.count, 0);
  if (!total) return null;
  return (
    <div className="log-burst">
      <Icon name="alert" size={16} />
      <b>{total} {f.plural(total, "error")} at {f.clockMs(untilMs).slice(0, 8)}</b>
      <ul>
        {causes.slice(0, 3).map(p => <li key={p.key} data-tip={p.title}><span className="log-burst__count">{p.count}×</span> {p.action ? `${p.action} · ` : ""}{p.title}</li>)}
        {causes.length > 3 ? <li className="log-burst__more">{causes.length - 3} more</li> : null}
      </ul>
      <IconButton icon="close" size="sm" variant="ghost" label="Stop pointing out these errors" onClick={() => showLogBurst(null)} />
    </div>
  );
}

/** One line. Kept as it is while its neighbours come and go: a busy log changes several times a second. */
const LogRow = memo(function LogRow({ line, fresh, pointed, onCopy }: { line: LogLine; fresh: boolean; pointed: boolean; onCopy: (hash: string) => void }) {
  const level = line.level === "error" ? (countsAsError(line) ? "error" : "race") : line.level ?? "info";
  // Order actions take the book's side colours; fills keep their own.
  const kind = line.kind ?? "";
  const tint = level !== "info" || !line.side ? null
    : kind === "fill" ? "fill" : /^(submit|cancel|modify|ack|cancel_ack|modify_ack|expired)$/.test(kind) ? (line.side === "buy" ? "bid" : "ask") : null;
  const explorer = txLink(line.instrument, line.transaction_hash);
  return (
    <div
      className={cx("log__line", `log__line--${level}`, tint && `log__line--${tint}`, pointed && level === "error" && "log__line--burst", fresh && "is-new")}
      data-tip={line.internal_order_id ? `Order ${line.internal_order_id}` : undefined}
    >
      <span className="log__time">{f.clockMs(Number(line.timestamp_ns) / 1e6)}</span>
      <span className="log__text">
        {LEVEL_WORD[level] ? <span className="sr-only">{LEVEL_WORD[level]}: </span> : null}
        {line.text}
        {line.reject_reason ? <em> {line.reject_reason}</em> : null}
      </span>
      {line.transaction_hash ? (
        <span className="log__tx">
          {explorer ? (
            <a className="log__hash" href={explorer} target="_blank" rel="noopener noreferrer" data-tip="Open in the explorer">
              {f.shortHash(line.transaction_hash)}
            </a>
          ) : <span className="log__hash">{f.shortHash(line.transaction_hash)}</span>}
          <button type="button" className="log__hash log__hash--copy" aria-label="Copy transaction hash" data-tip="Copy transaction hash" onClick={() => onCopy(line.transaction_hash!)}>
            <Icon name="copy" size={12} />
          </button>
        </span>
      ) : null}
    </div>
  );
});

/** Re-renders when the log or its filters change, not on every tick of the page. */
export const LogTab = memo(function LogTab({ strategyId }: { strategyId: string }) {
  useTopics("log");
  const status = state.logStatus.get(strategyId);
  const toast = useToast();
  const filter = ui.logFilter;
  const [query, setQuery] = useState("");
  const [follow, setFollow] = useState(true);
  // The stretch of time chosen on the strip, in one strategy's log.
  const [stretch, setStretch] = useState<{ id: string; window: TimeWindow } | null>(null);
  const list = useRef<HTMLDivElement>(null);

  // Errors count as read only while this log is actually on screen: the tab
  // in front, and the log scrolled into view rather than below the books.
  useEffect(() => {
    let inView = typeof IntersectionObserver === "undefined";
    const sync = () => setReadingLog(document.visibilityState === "visible" && inView ? strategyId : null);
    const observer = typeof IntersectionObserver === "undefined" ? null : new IntersectionObserver(entries => {
      inView = entries.some(entry => entry.isIntersecting);
      sync();
    }, { threshold: 0.25 });
    if (observer && list.current) observer.observe(list.current);
    sync();
    document.addEventListener("visibilitychange", sync);
    return () => {
      observer?.disconnect();
      document.removeEventListener("visibilitychange", sync);
      setReadingLog(null);
    };
  }, [strategyId]);

  const log = state.logs.get(strategyId);
  // Once its last line has aged out of the log there is nothing left to choose.
  const chosen = stretch?.id === strategyId && log?.length && stretch.window.to > lineMs(log[0]) ? stretch.window : null;
  const matching = useMemo(() => withoutRepeatedFeeds(log ?? []).filter(line => visible(line, filter, query)), [log, filter, query]);
  const found = useMemo(() => (chosen ? matching.filter(line => inWindow(lineMs(line), chosen)) : matching), [matching, chosen]);
  const lines = useMemo(() => found.slice(-SHOWN), [found]);
  // Live lines can come before the stored log: they are shown, but are not yet a history to draw.
  const reading = (status ?? "loading") === "loading";
  const waiting = reading && !log?.length;
  // A chosen window is read from its start; following resumes when it is let go.
  const following = follow && !chosen;
  const burst = ui.logBurst?.id === strategyId ? ui.logBurst : null;
  const keys = useMemo(() => lines.map(lineKey), [lines]);
  // New lines tint briefly; changing strategy or filter is a new list, not news.
  const fresh = useArrivals(keys, `${strategyId}|${filter}|${query}|${chosen?.from}|${chosen?.to}`);

  // Follow the newest line, scrolling only when the lines changed.
  const newest = keys[keys.length - 1];
  useLayoutEffect(() => {
    if (following && list.current) list.current.scrollTop = list.current.scrollHeight;
  }, [newest, keys.length, following]);
  useLayoutEffect(() => {
    if (chosen && list.current) list.current.scrollTop = 0;
  }, [chosen]);

  const onScroll = () => {
    const el = list.current;
    if (!el || chosen) return;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 24;
    if (atBottom !== follow) setFollow(atBottom);
  };

  const copy = useCallback((hash: string) => {
    navigator.clipboard?.writeText(hash).then(
      () => toast("Transaction hash copied", "ok", 1800),
      () => toast("Could not copy", "error", 4000),
    );
  }, [toast]);

  return (
    <Card flush>
      <CardHeader
        title="Log"
        subtitle={found.length > lines.length ? `Last ${SHOWN} of ${found.length.toLocaleString("en-US")} lines` : `${lines.length} ${f.plural(lines.length, "line")}`}
        actions={
          <>
            {chosen ? <Button size="sm" icon="close" aria-label={`Show the whole log, not only ${windowLabel(chosen)}`} onClick={() => setStretch(null)}>{windowLabel(chosen)}</Button> : null}
            <Segmented label="Log filter" value={filter} onChange={setLogFilter} options={FILTERS} />
            <SearchField value={query} onChange={setQuery} placeholder="Filter lines" aria-label="Filter log lines" className="log-search" />
            <Switch checked={following} onChange={on => { setFollow(on); if (on) setStretch(null); }}>Follow</Switch>
          </>
        }
      />
      {status === "error" ? <div role="alert">Stored log unavailable. Live lines may be incomplete. <Button size="sm" onClick={() => void loadLog(strategyId)}>Retry</Button></div> : null}
      {reading ? <Skeleton label="the log's times"><LogStripBone /></Skeleton> : null}
      {!reading && log?.length ? <LogStrip log={log} matching={matching} chosen={chosen} onChoose={window => setStretch(window && { id: strategyId, window })} /> : null}
      {burst ? <Burst lines={log ?? []} sinceMs={burst.sinceMs} untilMs={burst.untilMs} /> : null}
      {/* A busy strategy writes several lines a second: not read out as they arrive. */}
      <div className={cx("log", waiting && "log--waiting")} ref={list} onScroll={onScroll} role="log" aria-live="off" aria-label="Strategy log">
        {waiting ? <Skeleton label="the log"><LogBones /></Skeleton> : null}
        {lines.length === 0 && status === "ready" ? <EmptyState size="inline" title={chosen && !query && filter === "all" ? "Nothing was logged then" : query || chosen || filter !== "all" ? "No matching lines" : "No lines yet"} /> : null}
        {lines.map((line, index) => (
          <LogRow key={keys[index]} line={line} fresh={fresh.has(keys[index])} pointed={burst != null && within(line, burst.sinceMs, burst.untilMs)} onCopy={copy} />
        ))}
      </div>
    </Card>
  );
});
