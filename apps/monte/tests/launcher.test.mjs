import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync, realpathSync, rmSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { linkLauncher } from "../scripts/setup.mjs";
import { launch } from "../scripts/monte.mjs";

test("the launcher isolates both modes from inherited destinations and controls", async t => {
  const keys = ["MONTE_BACKEND", "MONTE_BACKEND_URL", "MONTE_CONTROL_TOKEN", "MONTE_CONTROLS",
    "MONTE_CLICK_TRADING", "MONTE_SETTINGS", "MONTE_SSH", "MOCK_CONTROL_TOKEN", "MOCK_EMBED_TOKEN"];
  const original = { ...process.env };
  t.after(() => {
    for (const key of keys) {
      if (key in original) process.env[key] = original[key];
      else delete process.env[key];
    }
  });
  for (const key of keys) process.env[key] = "1";
  const opened = [];
  let starts = 0;
  const open = env => { opened.push(env); return 17; };
  const mock = () => { starts++; return "synthetic"; };
  assert.equal(await launch([], open, mock), 17);
  assert.equal(await launch(["live"], open, mock), 17);
  assert.equal(starts, 1);
  assert.equal(opened[0].MONTE_BACKEND, "synthetic");
  assert.equal(opened[1].MONTE_BACKEND, undefined);
  for (const env of opened) {
    assert.equal(env.MONTE_CONTROLS, "0");
    assert.equal(env.MONTE_CLICK_TRADING, "0");
    for (const key of keys.filter(k => !["MONTE_BACKEND", "MONTE_CONTROLS", "MONTE_CLICK_TRADING"].includes(k))) {
      assert.equal(env[key], undefined);
    }
  }
});

test("help, invalid arguments and failed checks never launch the app", async () => {
  const forbidden = () => assert.fail("unexpected launch");
  for (const args of [["--help"], ["-h"]]) assert.equal(await launch(args, forbidden, forbidden), 0);
  for (const args of [["liv"], ["live", "--controls"], ["--check", "live"], ["live", "--check", "--check"]]) {
    await assert.rejects(launch(args, forbidden, forbidden), /Usage/);
  }
  await assert.rejects(launch([], forbidden, () => { throw new Error("mock unavailable"); }), /mock unavailable/);
});

test("setup is repeatable, works outside the checkout and protects existing commands", t => {
  const bin = join(tmpdir(), "monte-" + randomUUID());
  assert.equal(linkLauncher(bin), true);
  t.after(() => rmSync(bin, { force: true }));
  assert.equal(linkLauncher(bin), true);
  assert.equal(realpathSync(bin), realpathSync(new URL("../scripts/monte.mjs", import.meta.url)));
  const help = spawnSync(bin, ["--help"], { cwd: tmpdir(), encoding: "utf8", timeout: 10000 });
  assert.equal(help.status, 0, help.stderr);
  assert.match(help.stdout, /monte live --check/);
  unlinkSync(bin);
  writeFileSync(bin, "existing", { flag: "wx" });
  assert.equal(linkLauncher(bin), false);
  assert.equal(readFileSync(bin, "utf8"), "existing");
});
