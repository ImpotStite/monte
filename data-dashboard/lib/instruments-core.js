"use strict";

// The instruments table (`/`) and one instrument's history (`/instrument`).
// Both read the segment index through its (colo, exchange, instrument_id,
// stream, segment_start_ns, segment_end_ns) index, so neither scans it.

const { canonicalInstrumentId, storedInstrumentIds } = require("./venue-names");
const {
  DAY_NS, LOADED_STATUSES, SHOWN_STREAM, badRequest, buildSegmentDbConfigFromEnv, createNeonQuery,
  dailyCoverage, mergePeriods, nsToIso, sendError, sendJson, streamsSql,
} = require("./coverage-core");

const HOUR_NS = DAY_NS / 24;
// Recorders write one file per UTC-aligned window (DEFAULT_SEGMENT_SECONDS in
// crates/market_data/src/recorder_common.rs).
const WINDOW_NS = HOUR_NS / 4;
const MAX_PERIOD_ROWS = 100_000;
const MAX_GAPS = 200;
// Shorter breaks are reconnects rather than gaps worth listing.
const MIN_GAP_NS = 60_000_000_000;
// The newest segment appears only after its 15-minute window closes and is
// ingested, so a gap up to now counts only once it is longer than this.
const INGEST_LAG_NS = HOUR_NS;

// Streams that accompany the book and trades. A market whose snapshots
// still record while its book does not has no usable data, so these do not
// count, unless the market has nothing else.
const SIDE_STREAMS = ["snapshot", "snapshots", "orderbook_snapshots"];

function mainStreams(names) {
  const main = names.filter(name => !SIDE_STREAMS.includes(name));
  return main.length ? main : names;
}

function instrumentsHandler(req, res) {
  return handleInstrumentsRequest(req, res)
    .catch(error => sendError(res, error, "instruments request failed"));
}

async function handleInstrumentsRequest(req, res) {
  if (req.method !== "GET") {
    const error = badRequest("method not allowed");
    error.statusCode = 405;
    throw error;
  }
  const params = new URL(req.url || "/", "https://localhost").searchParams;
  const id = params.get("id");
  if (params.has("id") && !/^[^.\s]+\.\S+$/.test(id)) {
    throw badRequest("id must name an instrument, such as KURU1.MONUSDC");
  }
  const { databaseUrl, tableName } = buildSegmentDbConfigFromEnv(process.env);
  const query = await createNeonQuery(databaseUrl);
  const nowNs = Date.now() * 1_000_000;
  let payload;
  if (params.has("id")) payload = await loadInstrument({ query, tableName, id, nowNs });
  else if (params.get("coverage") === "1") payload = await loadDayCoverage({ query, tableName, nowNs });
  else payload = await loadInstruments({ query, tableName, nowNs });
  sendJson(res, 200, payload, { "Cache-Control": "s-maxage=60, stale-while-revalidate=300" });
}

// A segment of no length holds no recorded time. An instrument with nothing
// else is left out of the table and has no page.
const NOT_EMPTY = "t.segment_end_ns > t.segment_start_ns";
const SAME_STREAM = `t.colo = s.colo AND t.exchange = s.exchange
          AND t.instrument_id = s.instrument_id AND t.stream = s.stream
          AND t.status IN ${LOADED_STATUSES} AND ${NOT_EMPTY}`;

// Every instrument ever recorded, with the end of its newest segment in each colo.
async function loadInstruments({ query, tableName, nowNs }) {
  const rows = await query(`
    WITH ${streamsSql(tableName)}
    SELECT s.colo, s.instrument_id, s.stream, newest.segment_end_ns AS last_ns
    FROM streams s
    CROSS JOIN LATERAL (
      SELECT segment_end_ns FROM ${tableName} t
      WHERE ${SAME_STREAM}
      ORDER BY segment_start_ns DESC LIMIT 1
    ) newest
    WHERE s.${SHOWN_STREAM}`);
  const instruments = [...byInstrumentAndColo(rows)].map(([id, colos]) => ({
    id,
    colos: Object.fromEntries([...colos].map(([colo, streams]) =>
      [colo, { last_ns: Math.max(...mainRows(streams).map(row => Number(row.last_ns))) }])),
  })).sort((a, b) => a.id < b.id ? -1 : 1);
  const newest = new Map();
  for (const { colos } of instruments) {
    for (const [colo, { last_ns }] of Object.entries(colos)) {
      newest.set(colo, Math.max(last_ns, newest.get(colo) ?? 0));
    }
  }
  return {
    generated_at_ns: nowNs,
    colos: orderColos([...newest].map(([colo, last_ns]) => ({ colo, last_ns })), nowNs).map(({ colo }) => colo),
    instruments,
  };
}

// The percent of the last 24 hours each instrument has in each colo. It reads
// every recent segment, so the page asks for it separately and the table does
// not wait for it.
async function loadDayCoverage({ query, tableName, nowNs }) {
  // A segment that began before the 24 hours can reach into them. Segments
  // are 15-minute windows; starting a day earlier leaves ample room.
  const rows = await query(`
    WITH ${streamsSql(tableName)}
    SELECT s.colo, s.instrument_id, s.stream, (
      SELECT sum(upper(period) - lower(period)) FROM unnest((
        SELECT range_agg(int8range(greatest(t.segment_start_ns, $1::bigint), least(t.segment_end_ns, $2::bigint)))
        FROM ${tableName} t
        WHERE ${SAME_STREAM}
          AND t.segment_start_ns > $1::bigint - ${DAY_NS}
          AND t.segment_start_ns < $2::bigint
          AND t.segment_end_ns > $1::bigint
      )) period
    ) AS covered_ns
    FROM streams s
    WHERE s.${SHOWN_STREAM}`, [String(nowNs - DAY_NS), String(nowNs)]);
  const coverage = {};
  for (const [id, colos] of byInstrumentAndColo(rows)) {
    coverage[id] = Object.fromEntries([...colos].map(([colo, streams]) => {
      const covered = Math.max(...mainRows(streams).map(row => Number(row.covered_ns || 0)));
      return [colo, Math.round(covered / DAY_NS * 1000) / 10];
    }));
  }
  return { generated_at_ns: nowNs, coverage };
}

// A renamed venue's rows keep its old name; group them under the current one.
function byInstrumentAndColo(rows) {
  const instruments = new Map();
  for (const row of rows) {
    const id = canonicalInstrumentId(row.instrument_id);
    if (!instruments.has(id)) instruments.set(id, new Map());
    const colos = instruments.get(id);
    if (!colos.has(row.colo)) colos.set(row.colo, []);
    colos.get(row.colo).push(row);
  }
  return instruments;
}

function mainRows(rows) {
  const names = mainStreams(rows.map(row => row.stream));
  return rows.filter(row => names.includes(row.stream));
}

// One instrument's whole history, kept separate per colo.
async function loadInstrument({ query, tableName, id, nowNs, maxRows = MAX_PERIOD_ROWS }) {
  const ids = storedInstrumentIds(id);
  // OFFSET 0 keeps Postgres from merging the subquery into the join, where it
  // can choose to scan the whole table instead of one index range per colo.
  const rows = await query(`
    WITH RECURSIVE locations(colo) AS (
      (SELECT colo FROM ${tableName} ORDER BY colo LIMIT 1)
      UNION ALL
      SELECT following.colo FROM locations
      CROSS JOIN LATERAL (
        SELECT colo FROM ${tableName} WHERE colo > locations.colo ORDER BY colo LIMIT 1
      ) following
    ), segments AS (
      SELECT locations.colo, found.*,
        max(segment_end_ns) OVER (
          PARTITION BY locations.colo, stream ORDER BY segment_start_ns, segment_end_ns
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS previous_end
      FROM locations CROSS JOIN LATERAL (
        SELECT stream, segment_start_ns, segment_end_ns, byte_size FROM ${tableName} t
        WHERE t.colo = locations.colo AND t.exchange = ANY($1::text[])
          AND t.instrument_id = ANY($2::text[]) AND t.status IN ${LOADED_STATUSES}
          AND t.${SHOWN_STREAM} AND ${NOT_EMPTY}
        OFFSET 0
      ) found
    ), periods AS (
      SELECT *, count(*) FILTER (WHERE previous_end IS NULL OR segment_start_ns > previous_end) OVER (
        PARTITION BY colo, stream ORDER BY segment_start_ns, segment_end_ns ROWS UNBOUNDED PRECEDING
      ) AS period
      FROM segments
    )
    SELECT colo, stream, min(segment_start_ns) AS start_ns, max(segment_end_ns) AS end_ns,
      count(*) AS file_count, sum(byte_size) AS byte_size
    FROM periods GROUP BY colo, stream, period
    ORDER BY colo, stream, start_ns
    LIMIT ${maxRows + 1}`, [ids.map(name => name.slice(0, name.indexOf("."))), ids]);
  if (!rows.length) {
    const error = badRequest(`No recorded data for ${id}.`);
    error.statusCode = 404;
    throw error;
  }
  if (rows.length > maxRows) throw badRequest(`${id} has too many recording gaps to show.`);
  const colos = new Map();
  for (const row of rows) {
    if (!colos.has(row.colo)) colos.set(row.colo, new Map());
    const streams = colos.get(row.colo);
    if (!streams.has(row.stream)) streams.set(row.stream, []);
    streams.get(row.stream).push(row);
  }
  return {
    id: canonicalInstrumentId(id),
    generated_at_ns: nowNs,
    colos: orderColos([...colos].map(([colo, streams]) => coloHistory(colo, streams, nowNs)), nowNs),
  };
}

// Colos by name, except that those without data from the last week count as
// stopped and go at the end, newest data first.
function orderColos(colos, nowNs) {
  const recent = ({ last_ns }) => last_ns > nowNs - 7 * DAY_NS;
  const byName = (a, b) => a.colo < b.colo ? -1 : 1;
  return colos.sort((a, b) => recent(b) - recent(a)
    || (recent(a) ? 0 : b.last_ns - a.last_ns) || byName(a, b));
}

function coloHistory(colo, streams, nowNs) {
  const periodsOf = rows => mergePeriods(rows.map(row => [Number(row.start_ns), Number(row.end_ns)]));
  const main = mainStreams([...streams.keys()]);
  const periods = periodsOf(main.flatMap(name => streams.get(name)));
  const firstDay = Math.floor(Math.min(...[...streams.values()].map(rows => Number(rows[0].start_ns))) / DAY_NS) * DAY_NS;
  // Time too recent to be indexed is not missing, so the last day ends at the
  // newest data. Just after midnight, that leaves the new day out.
  const daily = merged => {
    const last = merged.at(-1)[1];
    return dailyCoverage(merged.map(([start_ns, end_ns]) => ({ start_ns, end_ns })), firstDay,
      nowNs - last > INGEST_LAG_NS ? nowNs : Math.min(last, nowNs));
  };
  const { gaps, gap_count } = findGaps(periods, nowNs);
  return {
    colo,
    first_date: nsToIso(firstDay).slice(0, 10),
    main_streams: main,
    first_ns: periods[0][0],
    last_ns: periods.at(-1)[1],
    daily: daily(periods),
    gaps,
    gap_count,
    streams: [...streams].map(([name, rows]) => {
      const merged = periodsOf(rows);
      return {
        name,
        first_ns: merged[0][0],
        last_ns: merged.at(-1)[1],
        covered_ns: merged.reduce((sum, [start, end]) => sum + end - start, 0),
        file_count: rows.reduce((sum, row) => sum + Number(row.file_count), 0),
        data_size_bytes: rows.reduce((sum, row) => sum + Number(row.byte_size), 0),
        daily: daily(merged),
      };
    }),
  };
}

// Breaks between recorded periods, newest first; the first can still be open.
// A recorder opens a window's file at its first event, and names it for the
// whole window unless it started or stopped partway through. So a gap between
// whole windows can be a silent market, while any other shows the recorder.
function gapKind({ start_ns, end_ns }) {
  if (start_ns % WINDOW_NS) return "stopped";
  return end_ns !== null && end_ns % WINDOW_NS ? "started" : "windows";
}

function findGaps(periods, nowNs) {
  const gaps = [];
  for (let index = 1; index < periods.length; index++) {
    const start_ns = periods[index - 1][1], end_ns = periods[index][0];
    if (end_ns - start_ns >= MIN_GAP_NS) gaps.push({ start_ns, end_ns });
  }
  const last = periods.at(-1)[1];
  if (nowNs - last > INGEST_LAG_NS) gaps.push({ start_ns: last, end_ns: null });
  return { gaps: gaps.reverse().slice(0, MAX_GAPS).map(gap => ({ ...gap, kind: gapKind(gap) })), gap_count: gaps.length };
}

module.exports = { instrumentsHandler, loadInstruments, loadDayCoverage, loadInstrument, mainStreams };
