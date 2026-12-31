import test from "node:test";
import assert from "node:assert/strict";
import { canAdd, METRICS, PRESETS, PRESET_KEYS, readColumns, visibleColumns } from "../src/lib/strategyColumns.ts";
import { DEFAULT_PREFS, validPrefs, type Prefs } from "../src/lib/prefs.ts";
import { moved } from "../src/lib/layout.ts";

test("Overview leads with PnL and its last hour, how near its limits it is, then what it cost", () => {
  assert.deepEqual(visibleColumns(DEFAULT_PREFS), [
    "pnl", "trend", "drawdown", "position", "volume", "fees", "mo16",
  ]);
  assert.deepEqual(PRESET_KEYS, ["overview", "risk", "execution", "markouts"]);
  for (const key of PRESET_KEYS) {
    const { columns } = PRESETS[key];
    assert.deepEqual(readColumns(columns), columns);
  }
  assert.ok(PRESETS.risk.columns.includes("drawdown"));
  assert.ok(PRESETS.execution.columns.includes("cancelRejects"));
});

test("a paired counter and its parts cannot appear twice", () => {
  assert.equal(canAdd(["rejections"], "cancelRejects"), false);
  assert.equal(canAdd(["submits"], "activity"), false);
  assert.equal(canAdd(["submits"], "cancels"), true);
  assert.deepEqual(readColumns(["submits", "cancels", "activity", "rejections", "rejects"]), ["submits", "cancels", "rejections"]);
  assert.deepEqual(readColumns(["position", "position", "missing", null, "constructor", "trend"]), ["position", "trend"]);
});

test("the paired columns stay available to a custom layout", () => {
  assert.deepEqual(readColumns(["activity", "rejections"]), ["activity", "rejections"]);
  assert.ok(METRICS.includes("activity"));
});

test("a local custom layout survives preset changes and keeps its order", () => {
  const customColumns = moved(PRESETS.overview.columns, 1, 0, false);
  const saved = validPrefs({ ...DEFAULT_PREFS, tableView: "risk", customColumns });
  assert.deepEqual(visibleColumns(saved), PRESETS.risk.columns);
  const restored = validPrefs({ ...JSON.parse(JSON.stringify(saved)), tableView: "custom" });
  assert.deepEqual(visibleColumns(restored), customColumns);
  assert.equal(visibleColumns(restored)[0], "trend");
  assert.equal(PRESETS.overview.columns[0], "pnl");
});

test("fixed columns alone are valid, invalid custom layouts fall back to Overview", () => {
  for (const customColumns of [null, {}, "volume", ["name", "missing"]]) {
    const saved = validPrefs({ ...DEFAULT_PREFS, tableView: "custom", customColumns } as Prefs);
    assert.equal(saved.tableView, "overview");
    assert.equal(saved.customColumns, null);
  }
  const fixed = validPrefs({ ...DEFAULT_PREFS, tableView: "custom", customColumns: [] });
  assert.equal(fixed.tableView, "custom");
  assert.deepEqual(visibleColumns(fixed), []);
});

test("only sort by visible columns, including a custom layout with mid offsets", () => {
  const sort = { key: "midOffset", dir: -1 } as const;
  const saved = validPrefs({ ...DEFAULT_PREFS, sort, tableView: "custom", customColumns: ["midOffset"] });
  assert.deepEqual(saved.sort, sort);
  assert.deepEqual(validPrefs({ ...saved, customColumns: ["pnl"] }).sort, DEFAULT_PREFS.sort);
  assert.deepEqual(validPrefs({ ...saved, tableView: "overview" }).sort, DEFAULT_PREFS.sort);
  assert.deepEqual(validPrefs({ ...saved, tableView: "risk" }).sort, sort);
  const status = { key: "telemetry", dir: 1 } as const;
  assert.deepEqual(validPrefs({ ...DEFAULT_PREFS, sort: status }).sort, DEFAULT_PREFS.sort, "status is no longer a column");
});
