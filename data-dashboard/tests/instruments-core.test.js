"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");

const { instrumentsHandler, loadInstruments, loadDayCoverage, loadInstrument, mainStreams } = require("../lib/instruments-core");

const DAY = 86_400_000_000_000;
const HOUR = DAY / 24;
const DAY0 = Date.parse("2026-06-01T00:00:00Z") * 1_000_000;
const tableName = '"segments"';
const returning = rows => async () => rows;

test("ignores side streams unless a market has nothing else", () => {
  assert.deepEqual(mainStreams(["events", "snapshots"]), ["events"]);
  assert.deepEqual(mainStreams(["incremental", "snapshot"]), ["incremental"]);
  assert.deepEqual(mainStreams(["snapshot"]), ["snapshot"]);
});

test("leaves funding and empty segments out of every query", async () => {
  const queries = [];
  const query = async sql => { queries.push(sql); return []; };
  await loadInstruments({ query, tableName, nowNs: DAY0 });
  await loadDayCoverage({ query, tableName, nowNs: DAY0 });
  // An instrument with nothing but funding has no page.
  await assert.rejects(loadInstrument({ query, tableName, id: "A.B", nowNs: DAY0 }), { statusCode: 404 });
  assert.equal(queries.length, 3);
  for (const sql of queries) {
    assert.match(sql, /\.stream <> 'funding'/);
    assert.match(sql, /t\.segment_end_ns > t\.segment_start_ns/);
  }
});

test("does not count time too recent to be indexed as missing", async () => {
  const daily = async (now, end) => {
    const result = await loadInstrument({ tableName, id: "A.B", nowNs: now, query: returning([{ colo: "fal",
      stream: "events", file_count: "1", byte_size: "1", start_ns: String(DAY0), end_ns: String(end) }]) });
    assert.deepEqual(result.colos[0].streams[0].daily, result.colos[0].daily);
    return result.colos[0].daily;
  };
  // Ten minutes into a day with nothing indexed yet, the day is left out.
  assert.deepEqual(await daily(DAY0 + 2 * DAY + HOUR / 6, DAY0 + 2 * DAY), [100, 100]);
  assert.deepEqual(await daily(DAY0 + DAY + 2 * HOUR, DAY0 + DAY + 1.5 * HOUR), [100, 100]);
  // Past the usual delay, the missing time counts.
  assert.deepEqual(await daily(DAY0 + DAY + 2 * HOUR, DAY0 + DAY), [100, 0]);
});

test("lists each instrument once, with its newest data in each colo", async () => {
  const result = await loadInstruments({ tableName, nowNs: DAY0 + DAY, query: returning([
    { colo: "fal", instrument_id: "KURU.MONUSDC", stream: "incremental", last_ns: String(DAY0) },
    { colo: "fal", instrument_id: "KURU1.MONUSDC", stream: "incremental", last_ns: String(DAY0 + 2 * HOUR) },
    // Snapshots that still record must not hide a book that stopped.
    { colo: "fal", instrument_id: "KURU1.MONUSDC", stream: "snapshot", last_ns: String(DAY0 + 9 * HOUR) },
    { colo: "tok", instrument_id: "BYBIT.BTCUSDT", stream: "events", last_ns: String(DAY0 + HOUR) },
  ]) });
  assert.deepEqual(result.colos, ["fal", "tok"]);
  assert.deepEqual(result.instruments, [
    { id: "BYBIT.BTCUSDT", colos: { tok: { last_ns: DAY0 + HOUR } } },
    { id: "KURU1.MONUSDC", colos: { fal: { last_ns: DAY0 + 2 * HOUR } } },
  ]);
});

test("reports the last day's coverage of the main stream", async () => {
  let params;
  const result = await loadDayCoverage({ tableName, nowNs: DAY0, query: async (_, values) => {
    params = values;
    return [
      { colo: "fal", instrument_id: "OKX.BTCUSDT", stream: "events", covered_ns: String(6 * HOUR) },
      { colo: "fal", instrument_id: "OKX.BTCUSDT", stream: "snapshot", covered_ns: String(DAY) },
      { colo: "tok", instrument_id: "OKX.BTCUSDT", stream: "events", covered_ns: null },
    ];
  } });
  assert.deepEqual(params, [String(DAY0 - DAY), String(DAY0)]);
  assert.deepEqual(result.coverage, { "OKX.BTCUSDT": { fal: 25, tok: 0 } });
});

test("shows one instrument's days and gaps, separately per colo", async () => {
  let params;
  const period = (colo, stream, start, end) => ({
    colo, stream, start_ns: String(start), end_ns: String(end), file_count: "4", byte_size: "10" });
  const result = await loadInstrument({ tableName, id: "KURU1.MONUSDC", nowNs: DAY0 + 3 * DAY, query: async (_, values) => {
    params = values;
    return [
      period("fal", "snapshot", DAY0, DAY0 + 3 * DAY),
      period("fal", "incremental", DAY0 + 12 * HOUR, DAY0 + DAY),
      period("fal", "incremental", DAY0 + 2 * DAY, DAY0 + 2 * DAY + 12 * HOUR),
      period("tok", "incremental", DAY0 + 2 * DAY, DAY0 + 3 * DAY - HOUR / 2),
    ];
  } });
  assert.deepEqual(params, [["KURU1", "KURU"], ["KURU1.MONUSDC", "KURU.MONUSDC"]]);
  const [fal, tok] = result.colos;
  assert.equal(fal.first_date, "2026-06-01");
  assert.deepEqual(fal.daily, [50, 0, 50]);
  assert.deepEqual(fal.streams.map(stream => [stream.name, stream.daily, stream.file_count]), [
    ["snapshot", [100, 100, 100], 4], ["incremental", [50, 0, 50], 8]]);
  assert.deepEqual(fal.gaps, [
    { start_ns: DAY0 + 2 * DAY + 12 * HOUR, end_ns: null, kind: "windows" },
    { start_ns: DAY0 + DAY, end_ns: DAY0 + 2 * DAY, kind: "windows" },
  ]);
  // The newest half hour is not indexed yet, which is not a gap.
  assert.deepEqual(tok.gaps, []);
});

test("puts colos recorded in the last week first, by name, then the newest", async () => {
  const order = async daysAgo => {
    const rows = Object.entries(daysAgo).map(([colo, days]) => ({ colo, stream: "events", file_count: "1", byte_size: "1",
      start_ns: String(DAY0 - days * DAY - HOUR), end_ns: String(DAY0 - days * DAY) }));
    const result = await loadInstrument({ tableName, id: "A.B", nowNs: DAY0, query: returning(rows) });
    return result.colos.map(history => history.colo);
  };
  assert.deepEqual(await order({ fal: 3, tok: 0 }), ["fal", "tok"]);
  assert.deepEqual(await order({ fal: 12, tok: 0 }), ["tok", "fal"]);
  assert.deepEqual(await order({ fal: 30, tok: 20 }), ["tok", "fal"]);
  assert.deepEqual(await order({ aaa: 30, fal: 12, tok: 0, univ: 1 }), ["tok", "univ", "fal", "aaa"]);
});

test("orders the table's colos by their newest data in any instrument", async () => {
  const row = (colo, instrument_id, days) => ({ colo, instrument_id, stream: "events", last_ns: String(DAY0 - days * DAY) });
  const result = await loadInstruments({ tableName, nowNs: DAY0, query: returning([
    row("fal", "A.B", 12), row("univ", "A.B", 1), row("tok", "A.B", 30), row("tok", "C.D", 0),
  ]) });
  assert.deepEqual(result.colos, ["tok", "univ", "fal"]);
});

test("tells whole missing windows from a recorder that stopped or started", async () => {
  const minute = HOUR / 60;
  const files = [[0, 15], [30, 40], [50, 60], [65, 75], [90, 180]];
  const result = await loadInstrument({ tableName, id: "A.B", nowNs: DAY0 + 3 * HOUR, query: returning(
    files.map(([start, end]) => ({ colo: "fal", stream: "events", file_count: "1", byte_size: "1",
      start_ns: String(DAY0 + start * minute), end_ns: String(DAY0 + end * minute) }))) });
  assert.deepEqual(result.colos[0].gaps.map(gap => [(gap.start_ns - DAY0) / minute, gap.kind]),
    [[75, "windows"], [60, "started"], [40, "stopped"], [15, "windows"]]);
});

test("refuses an unknown instrument, too many gaps, and a malformed ID", async () => {
  await assert.rejects(loadInstrument({ tableName, id: "NO.SUCH", nowNs: DAY0, query: returning([]) }),
    error => error.statusCode === 404);
  await assert.rejects(loadInstrument({ tableName, id: "A.B", nowNs: DAY0, maxRows: 1, query: returning([{}, {}]) }),
    error => error.statusCode === 400);
  let body;
  const res = { setHeader() {}, end(text) { body = text; } };
  await instrumentsHandler({ method: "GET", url: "/api/instruments?id=bad" }, res);
  assert.equal(res.statusCode, 400);
  assert.match(body, /must name an instrument/);
});
