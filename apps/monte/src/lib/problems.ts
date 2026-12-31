// A strategy's errors and warnings, gathered by what went wrong. A burst is
// one cause repeated at many prices: the cause and how often read at a
// glance, where the lines themselves have to be compared.

import { countsAsError } from "./health.ts";
import type { LogLine } from "./types.ts";

export interface Problem {
  key: string;
  /** What went wrong, in the venue's or the strategy's own words. */
  title: string;
  /** What was being done: "Submit", "Cancel", "Modify", or "" for the strategy itself. */
  action: string;
  level: "error" | "warn";
  count: number;
  lastMs: number;
}

const ACTION: Record<string, string> = { reject: "Submit", cancel_reject: "Cancel", modify_reject: "Modify" };

function read(line: LogLine): { title: string; action: string } {
  const action = ACTION[line.kind ?? ""] ?? "";
  // A change of mode reads as one: its message is only the reason.
  if (line.mode_change) return { action, title: (line.text ?? "").replace(/^[A-Z]+ /, "") };
  const message = line.message?.trim();
  return { action, title: message || (action ? line.reject_reason || "no reason given" : line.text ?? "") };
}

/** The same problem with other numbers in it is the same problem. */
const shape = (title: string) => title.replace(/0x[0-9a-f]+/gi, "#").replace(/\d[\d.,]*/g, "#");

/** Errors and warnings between two moments, one entry per cause, the latest first. Fill races are not problems. */
export function groupProblems(lines: readonly LogLine[], sinceMs = -Infinity, untilMs = Infinity): Problem[] {
  const groups = new Map<string, Problem>();
  for (const line of lines) {
    const level = line.level === "warn" ? "warn" : countsAsError(line) ? "error" : null;
    if (!level) continue;
    const at = Number(line.timestamp_ns) / 1e6;
    if (at < sinceMs || at > untilMs) continue;
    const { title, action } = read(line);
    const key = `${level}|${action}|${shape(title)}`;
    const group = groups.get(key);
    if (group) {
      group.count += 1;
      // The latest wording stands for the group.
      if (at >= group.lastMs) { group.lastMs = at; group.title = title; }
    } else {
      groups.set(key, { key, title, action, level, count: 1, lastMs: at });
    }
  }
  return [...groups.values()].sort((a, b) => b.lastMs - a.lastMs);
}
