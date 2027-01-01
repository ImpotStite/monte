import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { importResults } from "../src/features/simulations/importResults.ts";
import { caseAlerts, caseFigures, isImported, rejectReasons, setCompare, simView, toggleCompare } from "../src/lib/simulations.ts";

function file(path: string, value: unknown) {
  const name = path.split("/").at(-1)!;
  return Object.assign(new File([typeof value === "string" ? value : JSON.stringify(value)], name), { webkitRelativePath: path });
}
const spec = { start_ns: 1e9, end_ns: 2e9, instruments: ["X.AUSDC"], market_data_root: "private/path" };
const stats = { volume: 0.002, pass_volume: 0.001, num_fills: 2, num_submit_attempts: 4, num_submit_rejects: 1 };
const result = { pnl: 1, instr_stats: { "X.AUSDC": stats } };

test("local results keep only summary fields, with notes separate and raw paths out of links and storage", async () => {
  const files = [
    file("run/simulation.json", spec),
    file("run/summary.json", { ...result, gas_quote: 0.4, pnl_after_gas: 0.6, extra: "private" }),
    file("run/research.json", { title: "Test", hypothesis: "Check fills", pnl: 1000, secret: "private" }),
    file("run/states.csv", "private"), file("run/strategy.json", "private"),
  ];
  const run = await importResults(files);
  const sim = run.cases[0];
  assert.ok(isImported(sim.id));
  assert.equal((await importResults(files.reverse())).id, run.id);
  assert.equal(run.title, "Test");
  assert.deepEqual(run.notes, { hypothesis: "Check fills" });
  assert.doesNotMatch(JSON.stringify(run), /private/);
  assert.equal(run.specHash.length, 64);
  const fig = caseFigures(sim);
  assert.equal(fig.pnl, 1);
  assert.equal(fig.net, 0.6);
  assert.equal(fig.volume, 0.002);
  assert.equal(fig.rejectRate, 0.25);
  assert.equal(fig.maxExposure, null);
  assert.equal(fig.maxDrawdown, null);
  assert.equal(sim.pnl_trend, undefined);
});

test("a moved batch uses its own outputs in spec order even when the spec lives with case one", async () => {
  const strategy_cases = ["b", "a"].map(name => ({ name, output: { summary_json: `/old/path/${name}/summary.json` } }));
  const files = [
    file("copy/b/simulation.json", { ...spec, strategy_cases }),
    file("copy/a/summary.json", { ...result, pnl: -10 }),
    file("copy/b/summary.json", result),
  ];
  const run = await importResults(files);
  assert.deepEqual(run.cases.map(sim => [sim.name, sim.summary.pnl]), [["b", 1], ["a", -10]]);
  await assert.rejects(importResults(files.slice(0, 2)), /whole batch/);
  await assert.rejects(importResults([...files, file("copy/other/b/summary.json", result)]), /whole batch/);
});

test("no partial run, fallback to stale files or invented zeroes on malformed input", async () => {
  const config = file("run/simulation.json", spec);
  const fallback = file("run/result.json", result);
  await assert.rejects(importResults([fallback]), /single simulation/);
  await assert.rejects(importResults([config]), /Include summary/);
  await assert.rejects(importResults([file("run/simulation.json", { ...spec, end_ns: 0 }), fallback]), /window/);
  await assert.rejects(importResults([config, file("run/summary.json", "{")]), /JSON/);
  await assert.rejects(importResults([config, fallback, file("run/summary.json", result)]), /Ambiguous results/);
  await assert.rejects(importResults([file("run/a/simulation.json", spec), file("run/a/result.json", result),
    file("run/a/research.json", {}), file("run/research.json", {})]), /Two research/);
  await assert.rejects(importResults([file("run/simulation.json", { ...spec, instruments: ["X.BUSDC"] }), fallback]), /outside/);
  await assert.rejects(importResults([config, file("run/result.json", { ...result, pnl: null })]), /pnl/);
  await assert.rejects(importResults([config, file("run/result.json", { ...result, instr_stats: { "X.AUSDC": {} } })]), /num_fills/);
  await assert.rejects(importResults([config, fallback, file("run/research.json", { findings: ["bad"] })]), /findings/);
});

test("imported cases and backend cases never share a comparison, including via URL state", async () => {
  const run = await importResults([file("run/simulation.json", spec), file("run/result.json", result)]);
  const id = run.cases[0].id;
  setCompare([id, "backend"]);
  assert.deepEqual(simView().compare, [id]);
  toggleCompare("backend");
  assert.deepEqual(simView().compare, ["backend"]);
  toggleCompare(id);
  assert.deepEqual(simView().compare, [id]);
  setCompare([]);
});

test("real single and combined fixtures show the recorded results without inferring a PnL series", async () => {
  for (const [folder, output, count] of [
    ["lighter_btcusdcp_2026-10-26_023020_023120", "result.json", 1],
    ["kuru2_monusdc_20261204_multi_strategy", "summary.json", 5],
    ["hyperliquid_lighter_monusdcp_2026-12-15_204245_204355", "result.json", 1],
  ] as const) {
    const read = (name: string) => readFileSync(new URL(`../../../tests/fixtures/simulations/${folder}/${name}`, import.meta.url), "utf8");
    const run = await importResults(["simulation.json", output].map(name => file(`${folder}/${name}`, read(name))));
    assert.equal(run.cases.length, count);
    const raw = JSON.parse(read(output));
    for (const sim of run.cases) {
      const expected = raw.strategies?.[sim.name] ?? raw;
      const fig = caseFigures(sim);
      assert.equal(fig.pnl, expected.pnl);
      assert.equal(fig.maxDrawdown, null);
      if (sim.instruments.length > 1) {
        assert.equal(fig.volume, null);
        assert.equal(fig.passiveShare, null);
        assert.equal(fig.maxExposure, null);
        assert.equal(fig.quote, "USDC");
        const mixed = { ...sim, instruments: ["KURU2.MONUSDC", "X.MONAUSDP"] };
        assert.equal(caseFigures(mixed).quote, "");
      }
    }
  }
});

test("declared outputs take precedence over adjacent, archived and legacy results", async () => {
  const declared = (path: string) => ({ output: { summary_json: path } });
  const old = { ...result, pnl: 999 };
  const config = file("run/simulation.json", { ...spec, ...declared("run/current/summary.json") });
  const stale = [file("run/result.json", old), file("run/summary.json", old)];
  await assert.rejects(importResults([config, ...stale]), /Missing or ambiguous/);
  const files = [config, ...stale, file("run/current/summary.json", result)];
  assert.equal((await importResults(files)).cases[0].summary.pnl, result.pnl);

  const strategy_cases = ["a", "b"].map(name => ({ name, ...declared("run/current/" + name + "/summary.json") }));
  const partial = [
    file("run/simulation.json", { ...spec, strategy_cases }),
    file("run/summary.json", { strategies: { a: old, b: old } }),
    file("run/current/a/summary.json", result), file("run/archive/b/summary.json", old),
  ];
  await assert.rejects(importResults(partial), /Missing or ambiguous/);
  const batch = await importResults([...partial, file("run/current/b/summary.json", result)]);
  assert.deepEqual(batch.cases.map(sim => sim.summary.pnl), [1, 1]);
  await assert.rejects(importResults([file("run/simulation.json", {
    ...spec, strategy_cases: [strategy_cases[0], { name: "b" }],
  }), ...partial.slice(1)]), /Missing summary_json/);
});

test("inconsistent results fail before the cases reach the library", async () => {
  const load = (value: unknown) => importResults([file("run/simulation.json", spec), file("run/summary.json", value)]);
  await assert.rejects(load({ ...result, gas_quote: 2, pnl_after_gas: 200 }), /after gas/);
  await assert.rejects(load({ ...result, gas_quote: -2, pnl_after_gas: 3 }), /after gas/);
  await load({ ...result, pnl: 0.3, gas_quote: 0.1, pnl_after_gas: 0.2 });
  for (const inconsistent of [
    { min_position: 5, max_position: 2 },
    { min_position: -5, max_position: 2, ending_position: 3 },
    { num_fills: 0 }, { volume: 0, pass_volume: 0 }, { aggr_volume: 4 },
    { num_submit_rejects: 5 },
  ]) {
    await assert.rejects(load({ ...result, instr_stats: { "X.AUSDC": { ...stats, ...inconsistent } } }), /Inconsistent/);
  }
});

test("a folder rename preserves the id and spec hashes cover the original bytes", async () => {
  const { createHash } = await import("node:crypto");
  const source = "\uFEFF" + JSON.stringify(spec);
  const load = (root: string) => importResults([file(root + "/simulation.json", source), file(root + "/summary.json", result)]);
  const original = await load("before");
  assert.equal(original.specHash, createHash("sha256").update(source).digest("hex"));
  assert.equal(original.id, (await load("after")).id);
});

test("exact replay time, fees and case-specific positions govern comparison", async () => {
  const { comparisonWarning } = await import("../src/lib/simulations.ts");
  const load = async (delta: number, overrides = {}) => {
    const json = JSON.stringify({ ...spec, ...overrides })
      .replace("1000000000", String(1792981820000000000n + BigInt(delta)))
      .replace('"end_ns":2000000000', '"end_ns":1792981880000000000');
    const data = "gas" in overrides ? { ...result, gas_quote: 0, pnl_after_gas: result.pnl } : result;
    return (await importResults([file("run/simulation.json", json), file("run/summary.json", data)])).cases[0];
  };
  const a = await load(0);
  const b = await load(1);
  assert.equal(b.replay?.start, "1792981820000000001");
  assert.match(comparisonWarning([a, b]), /windows/);
  assert.equal(comparisonWarning([a, await load(0)]), "");
  for (const overrides of [{ fees_bps: { "X.AUSDC": { maker: 1 } } }, { gas: { "X.AUSDC": {} } }, { simulator: { latency_model: { type: "constant_receive", cancel_ms: 20 } } }]) {
    assert.match(comparisonWarning([a, await load(0, overrides)]), /conditions/);
  }
  const strategy_cases = [{ name: "a" }, { name: "b", starting_positions: { "X.AUSDC": 2 } }];
  const batch = await importResults([file("run/simulation.json", { ...spec, strategy_cases }),
    file("run/summary.json", { strategies: { a: result, b: result } })]);
  assert.match(comparisonWarning(batch.cases), /conditions/);
  const simulators = [{ instrument: "X.AUSDC", latency_model: { type: "constant_receive", cancel_ms: 20 } }];
  const stressed = await importResults([
    file("run/simulation.json", { ...spec, strategy_cases: [{ name: "a" }, { name: "b", simulators }] }),
    file("run/summary.json", { strategies: { a: result, b: result } })]);
  assert.match(comparisonWarning(stressed.cases), /conditions/);
});

test("small differences stay visible and reselecting a source keeps the comparison", async () => {
  const { caseAmount, setSimulationSource } = await import("../src/lib/simulations.ts");
  assert.equal(caseAmount(1.001, "USDC", true), "+1.001 USDC");
  assert.equal(caseAmount(1.004, "USDC", true), "+1.004 USDC");
  assert.match(caseAmount(1, "", true), /Unit unavailable/);
  const run = await importResults([file("run/simulation.json", spec), file("run/result.json", result)]);
  setCompare([run.cases[0].id]);
  setSimulationSource("local");
  assert.deepEqual(simView().compare, [run.cases[0].id]);
  setSimulationSource("backend");
  assert.deepEqual(simView().compare, []);
});

test("relocation needs independent evidence from the spec directory", async () => {
  const strategy_cases = ["a", "b"].map(name => ({ name, output: { summary_json: `original/current/${name}/summary.json` } }));
  const files = [file("copy/simulation.json", { ...spec, strategy_cases }),
    file("copy/a/summary.json", result), file("copy/b/summary.json", result)];
  await assert.rejects(importResults(files), /Missing or ambiguous/);
});

test("temporary storage supports direct lookup, paging, pinned links and removal", async () => {
  const { saveRun, removeRun, readPage, readRun } = await import("../src/features/simulations/library.ts");
  const runs = [];
  for (let i = 0; i < 13; i++) {
    const run = await importResults([file("run/simulation.json", spec), file("run/result.json", { ...result, pnl: i })]);
    await saveRun(run);
    runs.push(run);
  }
  await saveRun(runs[12]);
  const page = await readPage(10, [runs[0].id]);
  assert.equal(page.total, 13);
  assert.equal(page.runs.length, 11);
  assert.equal(page.runs[0].id, runs[12].id);
  assert.equal(page.runs.at(-1)?.id, runs[0].id);
  assert.equal((await readRun(runs[1].id))?.cases[0].summary.pnl, 1);
  for (const run of runs) await removeRun(run.id);
  assert.equal(await readRun(runs[1].id), undefined);
  assert.equal((await readPage(10, [])).total, 0);
});

test("declared gas and closing valuation must agree with the summary", async () => {
  const withGas = { ...spec, gas: { "X.AUSDC": {} } };
  await assert.rejects(importResults([file("run/simulation.json", withGas), file("run/summary.json", result)]), /Missing gas/);
  const marked = { ...stats, ending_position: 5, ending_mark_price: 2 };
  const load = (closed_usd: number) => importResults([file("run/simulation.json", spec),
    file("run/result.json", { ...result, closed_usd, instr_stats: { "X.AUSDC": marked } })]);
  await load(-9);
  await assert.rejects(load(10), /ending marks/);
});

test("what cut a run short survives the import, and leaves the ID of other runs alone", async () => {
  const load = (summary: unknown) => importResults([file("run/simulation.json", spec), file("run/summary.json", summary)]);
  const plain = await load(result);
  assert.deepEqual(Object.keys(plain.cases[0].summary), ["pnl", "instr_stats"]);
  assert.equal((await load({ ...result, ignore_drawdown_limits: false, paused: {} })).id, plain.id);

  const alerts = {
    stopped_mode: { at_ns: 1.5e9, cause: "submit_rejects", reason: "10 rejects in a row" },
    paused: { feeds_invalid: { count: 1, seconds: 0.25 } },
    missing_books: { "X.AUSDC": { open_since_ns: 1.75e9 } },
    silent_feeds: { "Y.BUSDC": { holds: 2, held_seconds: 1.5 } },
  };
  const rejected = { ...stats, submit_reject_reasons: { invalid_tick: 1 } };
  const run = await load({ ...result, ...alerts, instr_stats: { "X.AUSDC": rejected } });
  const { summary } = run.cases[0];
  for (const [key, value] of Object.entries(alerts)) assert.deepEqual(summary[key as keyof typeof summary], value);
  assert.equal(caseAlerts(run.cases[0]).length, 3);
  assert.deepEqual(rejectReasons(run.cases[0]), [{ reason: "invalid_tick", submits: 1, cancels: 0 }]);
  assert.notEqual(run.id, plain.id);

  for (const [bad, message] of [
    [{ stopped_mode: { at_ns: 1 } }, /stopped_mode/],
    [{ paused: { feeds_invalid: { count: 1, seconds: -1 } } }, /paused/],
    [{ missing_books: { "no dot": { open_since_ns: 1 } } }, /missing_books/],
    [{ instr_stats: { "X.AUSDC": { ...rejected, submit_reject_reasons: { invalid_tick: 2 } } } }, /reject reasons/],
  ] as const) await assert.rejects(load({ ...result, ...bad }), message);
});
