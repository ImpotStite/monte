import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { importResults } from "../src/features/simulations/importResults.ts";
import { readPage, removeRun, saveRun } from "../src/features/simulations/library.ts";
import { baselineOf, deltaText, readStudy } from "../src/features/simulations/research.ts";
import { comparisonWarning, setBaseline, setCompare, simView } from "../src/lib/simulations.ts";

const spec = { start_ns: "100", end_ns: "200", instruments: ["X.AUSDC"], strategy_cases: [{name: "A"}, {name: "B"}] };
const stats = { volume: 2, pass_volume: 1, num_fills: 2, num_submit_attempts: 4, num_submit_rejects: 1 };
const result = { pnl: 1, instr_stats: { "X.AUSDC": stats } };
const summary = { strategies: { A: result, B: { ...result, pnl: -1 } } };
const hash = (value: object) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

function review(notes: object) {
  return importResults([["simulation.json", spec], ["summary.json", summary], ["research.json", notes]].map(
    ([name, data]) => new File([JSON.stringify(data)], String(name))));
}

test("suggested baseline is independent of order and user choice is cleared on deselection", async () => {
  const { cases } = await review({ baseline: "B" });
  const [a, b] = cases;
  assert.equal(baselineOf(cases), b);
  setCompare([a.id, b.id]);
  setBaseline(a.id);
  assert.equal(baselineOf(cases, simView().baseline), a);
  setCompare([b.id]);
  assert.equal(simView().baseline, undefined);
  setBaseline(a.id);
  assert.equal(simView().baseline, undefined);
  setCompare([]);
  await assert.rejects(review({ baseline: "C" }), /baseline/);
});

test("deltas preserve units, signs and missing values", () => {
  assert.equal(deltaText(0.85, 0.8, "pp"), "+5 pp");
  assert.equal(deltaText(0.01, 0.02, "pp"), "−1 pp");
  assert.equal(deltaText(13, 10, "USDC"), "+3 USDC");
  assert.equal(deltaText(0.1 + 0.2, 0.3, ""), "No change");
  assert.equal(deltaText(1e-10, 0, ""), "+1.000e-10");
  assert.equal(deltaText(null, 0, ""), null);
  assert.equal(deltaText(0, null, ""), null);
});

test("training and evaluation remain separate even for identical periods", async () => {
  const training = await review({ phase: "training" });
  const heldOut = await review({ phase: "out_of_sample", training_end_ns: "100" });
  assert.equal(comparisonWarning(training.cases), "");
  assert.match(comparisonWarning([training.cases[0], heldOut.cases[1]]), /Different research phases/);
  assert.match(comparisonWarning([training.cases[0], (await review({})).cases[1]]), /Different research phases/);
  await assert.rejects(review({ phase: "validation", training_end_ns: "101" }), /overlaps/);
  await assert.rejects(review({ phase: "training", training_end_ns: "199" }), /extends past/);
  await assert.rejects(review({ phase: "constructor" }), /Unknown/);
  await assert.rejects(review({ recorded_at: "2026-01-01" }), /timestamp/);
  const cutoff = "1767225600000000001";
  assert.throws(() => readStudy({ phase: "out_of_sample", training_end_ns: cutoff }, [],
    "1767225600000000000", "1767225600000000002"), /overlaps/);
});

test("report binds raw spec and summary while retaining distinct experiment times", async () => {
  const notes = { spec_sha256: hash(spec), summary_sha256: hash(summary), recorded_at: "2026-01-01T00:00:00Z" };
  const run = await review(notes);
  assert.equal(run.id, (await review({ ...notes, findings: "Updated" })).id);
  assert.notEqual(run.id, (await review({ ...notes, recorded_at: "2026-01-01T00:00:01Z" })).id);
  await assert.rejects(review({ ...notes, spec_sha256: hash(summary) }), /spec differs/);
  await assert.rejects(review({ ...notes, summary_sha256: hash(spec) }), /summary differs/);
});

test("history groups all pages by normalized hypothesis and keeps linked cases separate", async () => {
  const runs = await Promise.all(Array.from({ length: 13 }, (_, i) => review({
    hypothesis: i === 0 ? undefined : i % 2 ? "Check   exposure" : "check exposure",
    phase: i % 2 ? "training" : "validation",
    recorded_at: new Date(i * 1000).toISOString(),
  })));
  for (const run of [...runs].reverse()) await saveRun(run);
  const index = await readPage(10, [], null);
  assert.equal(index.groups.length, 2);
  assert.equal(index.groups[0].ids.length, 12);
  assert.equal(index.groups[1].label, "No hypothesis");
  assert.deepEqual(index.groups[0].phases, new Set(["training", "validation"]));
  assert.deepEqual(index.runs, []);
  const page = await readPage(10, [runs[0].id], "check exposure");
  assert.equal(page.total, 12);
  assert.equal(page.visible.length, 10);
  assert.equal(page.visible[0], runs[12].id);
  assert.equal(page.runs.length, 11);
  assert.ok(!page.visible.includes(runs[0].id));
  assert.deepEqual((await readPage(10, [], "")).visible, [runs[0].id]);
  for (const run of runs) await removeRun(run.id);
  assert.equal((await readPage(10, [], null)).groups.length, 0);
});
