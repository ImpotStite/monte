import { test } from "node:test";
import assert from "node:assert/strict";
import { readLine } from "../src/lib/logLine.ts";
import { groupProblems } from "../src/lib/problems.ts";
import type { LogLine } from "../src/lib/types.ts";

let id = 0;
const line = (second: number, level: string, text: string, extra: Partial<LogLine> = {}): LogLine =>
  readLine({ id: ++id, timestamp_ns: second * 1e9, level, text, ...extra });

const log = [
  line(1, "info", "ACK SUB Ask 70 LIT @ 2.4767 USDC", { kind: "ack" }),
  line(2, "error", "REJ MOD Bid 6000 MON @ 0.009135 USDC: post-only order would have crossed", { kind: "modify_reject" }),
  line(3, "error", "REJ MOD Ask 6000 MON @ 0.0091 USDC: post-only order would have crossed", { kind: "modify_reject" }),
  line(4, "error", "REJ SUB Bid 6000 MON @ 0.009255 USDC: post-only order would have crossed", { kind: "reject" }),
  line(5, "warn", "feed KURU.MONUSDC gapped; holding orders", { kind: "warn" }),
  line(90, "error", "ERROR strategy mode Normal -> Stopped: drawdown 412.5 reached 400", { kind: "error" }),
  line(95, "error", "ERROR strategy mode Normal -> Stopped: drawdown 413 reached 400", { kind: "error" }),
];

test("a cause repeated at many prices is one problem, counted", () => {
  const problems = groupProblems(log);
  assert.deepEqual(problems.map(p => [p.action, p.title, p.count, p.level]), [
    ["", "strategy mode Normal -> Stopped: drawdown 413 reached 400", 2, "error"],
    ["", "feed KURU.MONUSDC gapped; holding orders", 1, "warn"],
    ["Submit", "post-only order would have crossed", 1, "error"],
    ["Modify", "post-only order would have crossed", 2, "error"],
  ]);
});

test("a window leaves out what came before and after it", () => {
  assert.deepEqual(groupProblems(log, 4_500, 6_000).map(p => p.level), ["warn"]);
  assert.equal(groupProblems(log, 60_000).length, 1);
  assert.deepEqual(groupProblems([]), []);
});

test("a reject with no text falls back to its code", () => {
  const [problem] = groupProblems([line(1, "error", "REJ CXL Bid 70 LIT @ 2.4 USDC", { kind: "cancel_reject", reject_reason: "UnknownOrder" })]);
  assert.deepEqual([problem.action, problem.title], ["Cancel", "UnknownOrder"]);
});
