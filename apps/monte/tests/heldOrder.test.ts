import assert from "node:assert/strict";
import { test } from "node:test";
import { keepOrder } from "../src/lib/heldOrder.ts";

const same = (key: string) => key;

test("rows keep the place they were shown in when the sort moves them", () => {
  assert.deepEqual(keepOrder(["c", "a", "b"], same, ["a", "b", "c"]), ["a", "b", "c"]);
});

test("a row that leaves closes its gap, and new rows go last in their own order", () => {
  assert.deepEqual(keepOrder(["y", "c", "x", "a"], same, ["a", "b", "c"]), ["a", "c", "y", "x"]);
});

test("the list given is not changed", () => {
  const rows = ["b", "a"];
  keepOrder(rows, same, ["a", "b"]);
  assert.deepEqual(rows, ["b", "a"]);
});
