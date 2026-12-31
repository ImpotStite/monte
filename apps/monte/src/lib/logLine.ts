// The one place that knows how the backend writes a line of a strategy's log.
// It sends each part of an order in a field of its own and leaves the text to
// the console; before that, some were only in the text it had written for the
// line. Either way the rest of the console reads the fields, and shows the text.

import { parseMarket } from "./market.ts";
import type { LogLine } from "./types.ts";

/** How each thing that happens to an order is written. */
const VERB: Record<string, string> = {
  submit: "SUB", cancel: "CXL", modify: "MOD",
  ack: "ACK SUB", cancel_ack: "ACK CXL", modify_ack: "ACK MOD",
  reject: "REJ SUB", cancel_reject: "REJ CXL", modify_reject: "REJ MOD",
  fill: "FILL", expired: "EXP",
};

const isReject = (kind: string) => kind === "reject" || kind.endsWith("_reject");

const levelOf = (kind: string) => (kind === "error" || isReject(kind) ? "error" : kind === "warn" ? "warn" : "info");

// Kept: making one for each number takes longer than all the rest of a line.
const plain = new Intl.NumberFormat("en-US", { useGrouping: false, maximumFractionDigits: 20 });

/** All the digits a price has, and none of what binary fractions add to it. */
const number = (value: number | null | undefined) => (value != null && Number.isFinite(value) ? plain.format(Number(value.toPrecision(12))) : "?");

/** "ACK SUB Bid 120 MON @ 0.0341 USDC"; a refusal ends with its reason. */
function write(line: LogLine): string {
  const kind = line.kind ?? "";
  const verb = VERB[kind];
  if (!verb) return kind === "note" || !kind ? line.message ?? "" : `${kind.toUpperCase()} ${line.message ?? ""}`.trimEnd();
  let order = line.internal_order_id ?? "unknown order";
  if (line.instrument) {
    const { base, quote } = parseMarket(line.instrument);
    order = `${line.side === "buy" ? "Bid" : line.side === "sell" ? "Ask" : "?"} ${number(line.quantity)} ${base} @ ${number(line.price)} ${quote}`.trimEnd();
  }
  return `${verb} ${order}${isReject(kind) ? `: ${line.message ?? "no reason"}` : ""}`;
}

/** The parts of a line sent as text only. */
function parse(line: LogLine): Partial<LogLine> {
  const text = line.text ?? "";
  const kind = line.kind ?? "";
  if (!VERB[kind]) {
    const prefix = `${kind.toUpperCase()} `;
    return { message: text.startsWith(prefix) ? text.slice(prefix.length) : text };
  }
  const order = /(Bid|Ask) ([\d.]+) \S+ @ ([\d.]+)/.exec(text);
  const reason = isReject(kind) ? /: (.+)$/s.exec(text)?.[1] : undefined;
  return {
    ...(order ? { side: order[1] === "Bid" ? "buy" : "sell", quantity: Number(order[2]), price: Number(order[3]) } : null),
    message: reason === "no reason" ? null : reason ?? null,
  };
}

/** A line as the backend sent it, with every field the console reads. */
export function readLine(sent: LogLine): LogLine {
  const asText = Boolean(sent.text) && sent.price == null && sent.message == null;
  const line = asText ? { ...sent, ...parse(sent) } : { ...sent };
  line.level ??= levelOf(line.kind ?? "");
  // A strategy not restarted since says which order was replaced in its message.
  const replaces = line.kind === "modify_ack" ? /^replaces (.+)$/.exec(line.message ?? "")?.[1] : undefined;
  if (replaces) Object.assign(line, { replaces_order_id: line.replaces_order_id ?? replaces, message: null });
  line.text ||= write(line);
  line.new_session = line.kind === "new_session" || ((line.kind ?? "note") === "note" && /^new session\b/.test(line.text));
  return line;
}

/**
 * The lines held that are from the same run of the backend as the ones it
 * sends now: it counts its lines from 1 each time it starts. A line sent with
 * the number of a held one, or a lower one, but written later is from a new
 * run, and that one and all before it are from the old. Later by more than a
 * moment, as lines a moment apart can swap places. Both lists are in order.
 */
export function sameRun(held: LogLine[], sent: readonly LogLine[]): LogLine[] {
  let next = 0;
  let latest = -Infinity;
  let old = 0;
  held.forEach((line, i) => {
    if (line.id == null) return;
    for (; next < sent.length && (sent[next].id ?? -Infinity) <= line.id; next++) {
      if (sent[next].id != null) latest = Math.max(latest, Number(sent[next].timestamp_ns));
    }
    if (latest - Number(line.timestamp_ns) > 1e9) old = i + 1;
  });
  return old ? held.slice(old) : held;
}

/**
 * A log without the feed statuses another line already explains. A missing
 * book often has none, so what stays is a feed that lost its book, and the
 * first time it is valid after that.
 */
export function withoutRepeatedFeeds(lines: readonly LogLine[]): LogLine[] {
  /** The feeds last seen with a book. Each starts a session without one. */
  const seeded = new Set<string>();
  return lines.filter(line => {
    if (line.new_session) seeded.clear();
    if (!line.feed_status) return true;
    const feed = line.instrument ?? "";
    if (line.feed_status.valid) {
      const news = !seeded.has(feed);
      seeded.add(feed);
      return news;
    }
    const lost = line.feed_status.problems.includes("unseeded");
    if (lost) seeded.delete(feed);
    return lost;
  });
}
