"use strict";

const { instrumentFamily } = require("../instrument-family");
const { canonicalInstrumentId, canonicalVenue, storedVenues } = require("./venue-names");

const crypto = require("crypto");
const { cachedCatalogValue, invalidateCatalogCache } = require("./coverage-cache");

// Each colo records its own copy of a market, under its own prefixes and
// with its own rows in the segment index; coverage shows one colo at a time.
// An installation names its own colos; the name rule matches
// `src/monte/market_data/colo.py`.
const COLO_NAME = /^[a-z][a-z0-9]{1,15}$/;
const DEFAULT_COLO = "fal";

function requireColo(colo) {
  if (typeof colo !== "string" || !COLO_NAME.test(colo)) {
    throw new Error(`colo must be 2 to 16 lowercase letters or digits, starting with a letter, such as 'fal', not ${JSON.stringify(colo)}`);
  }
  return colo;
}

// The colo coverage shows when the page names none: `DATA_DASHBOARD_COLO`,
// else `fal`.
function defaultColo(env) {
  const value = typeof env.DATA_DASHBOARD_COLO === "string" ? env.DATA_DASHBOARD_COLO.trim() : "";
  return requireColo(value || DEFAULT_COLO);
}
const CATALOG_PREFIX = "catalog/v1";
const DEFAULT_REGION = "fsn1";
const DEFAULT_SEGMENTS_TABLE = "market_data_segments";
const DAY_NS = 86_400_000_000_000;
// The API is public. The page's date grid shows 60 days; a request may span
// a quarter, so a range picked across grid pages still loads.
const MAX_RANGE_DAYS = 92;
// A summary merges each stream's contiguous segments into periods in the
// database, so its rows grow with gaps in recording, not with days. A range
// with more periods than this is refused rather than cut short.
const MAX_PERIOD_ROWS = 100_000;
// A request for every segment (no summary=1) returns one row per stream's
// 15-minute window; it is counted first and refused past this.
const MAX_DETAIL_ROWS = 50_000;
// Markets listed for the filters; past this the list is left out.
const MAX_OPTION_ROWS = 10_000;
const LOADED_STATUSES = "('closed_local', 'upload_pending', 'uploading', 'uploaded', 'verified')";
// Funding history is collected apart from the recorders, as one file per day,
// so the dashboard leaves it out: it would look like a market still recording.
const SHOWN_STREAM = "stream <> 'funding'";
const TABLE_RE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;

function coverageHandler(req, res) {
  return handleCoverageRequest(req, res).catch((error) => sendError(res, error, "coverage request failed"));
}

// A client sees the message of a request it got wrong. Anything else, such as
// a database or configuration error, is logged here and reported generically.
function sendError(res, error, genericMessage) {
  const status = error.statusCode || 500;
  if (status >= 500) console.error(`${genericMessage}:`, error);
  sendJson(res, status, {
    ...(status < 500 ? error.publicPayload : {}),
    error: status < 500 && error.publicMessage ? error.publicMessage : genericMessage,
  });
}

function badRequest(message) {
  const error = new Error(message);
  error.statusCode = 400;
  error.publicMessage = message;
  return error;
}

async function handleCoverageRequest(req, res) {
  if (req.method === "OPTIONS") {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type");
    res.statusCode = 204;
    res.end();
    return;
  }
  if (req.method !== "GET") {
    const error = new Error("method not allowed");
    error.statusCode = 405;
    error.publicMessage = "method not allowed";
    throw error;
  }

  const requestUrl = new URL(req.url || "/", `https://${req.headers.host || "localhost"}`);
  if (requestUrl.searchParams.get("colos") === "1") {
    const { databaseUrl, tableName } = buildSegmentDbConfigFromEnv(process.env);
    return sendColos(res, await createNeonQuery(databaseUrl), tableName);
  }
  const hasStart = requestUrl.searchParams.has("start");
  const hasEnd = requestUrl.searchParams.has("end");
  const todayStartNs = Date.parse(`${new Date().toISOString().slice(0, 10)}T00:00:00Z`) * 1_000_000;
  const defaultEndNs = hasStart ? Date.now() * 1_000_000 : todayStartNs;
  const endNs = hasEnd
    ? parseIsoToNs(requestUrl.searchParams.get("end"))
    : defaultEndNs;
  const startNs = hasStart
    ? parseIsoToNs(requestUrl.searchParams.get("start"))
    : endNs - DAY_NS;
  if (!(Number.isFinite(startNs) && Number.isFinite(endNs)) || startNs >= endNs) {
    throw badRequest("start must be before end");
  }
  if (endNs - startNs > MAX_RANGE_DAYS * DAY_NS) {
    throw badRequest(`Select at most ${MAX_RANGE_DAYS} days.`);
  }

  const exchanges = requestUrl.searchParams.has("exchange")
    ? requestUrl.searchParams.getAll("exchange").filter(Boolean).flatMap(value => storedVenues(value))
    : null;
  const summary = requestUrl.searchParams.get("summary") === "1";
  const colo = requestUrl.searchParams.get("colo") || defaultColo(process.env);
  try {
    requireColo(colo);
  } catch (error) {
    throw badRequest(error.message);
  }
  const dbConfig = buildSegmentDbConfigFromEnv(process.env);
  const coverage = await loadCoverageFromDatabase({
    query: await createNeonQuery(dbConfig.databaseUrl),
    tableName: dbConfig.tableName,
    sourceLabel: `${dbConfig.sourceLabel} (${colo})`,
    colo,
    exchanges,
    startNs,
    endNs,
    detail: !summary,
  });
  const families = requestUrl.searchParams.has("family")
    ? requestUrl.searchParams.getAll("family").filter(Boolean).map(value => value.toUpperCase()) : null;
  const response = summary ? summarizeCoverage(coverage, families) : coverage;
  sendJson(res, 200, response, {
    "Cache-Control": requestUrl.searchParams.get("refresh") === "1"
      ? "no-store" : "s-maxage=60, stale-while-revalidate=300",
  });
}

function dailyCoverage(periods, startNs, endNs) {
  const values = [];
  let index = 0;
  for (let day = Math.floor(startNs / DAY_NS) * DAY_NS; day < endNs; day += DAY_NS) {
    const start = Math.max(day, startNs), end = Math.min(day + DAY_NS, endNs);
    while (index < periods.length && periods[index].end_ns <= start) index++;
    let covered = 0;
    for (let i = index; i < periods.length && periods[i].start_ns < end; i++) {
      covered += Math.max(0, Math.min(end, periods[i].end_ns) - Math.max(start, periods[i].start_ns));
    }
    values.push(Math.round(coveragePct(covered, start, end) * 100) / 100);
  }
  return values;
}

function summarizeCoverage(coverage, families = null) {
  const aggregate = instruments => {
    const periods = mergePeriods(instruments.flatMap(instrument =>
      instrument.periods.map(period => [period.start_ns, period.end_ns])));
    const covered = coveredNs(periods);
    return {
      instrument_count: instruments.length,
      file_count: instruments.reduce((sum, instrument) => sum + instrument.file_count, 0),
      data_size_bytes: instruments.reduce((sum, instrument) => sum + instrument.data_size_bytes, 0),
      covered_ns: covered,
      coverage_pct: coveragePct(covered, coverage.start_ns, coverage.end_ns),
    };
  };
  const selected = coverage.exchanges.map(exchange => ({ ...exchange,
    instruments: exchange.instruments.filter(instrument =>
      families === null || families.includes(instrumentFamily(instrument.raw_id, exchange.name))),
  })).filter(exchange => exchange.instruments.length);
  const totals = aggregate(selected.flatMap(exchange => exchange.instruments));
  const exchanges = selected.map(exchange => ({ ...exchange, ...aggregate(exchange.instruments),
    instruments: exchange.instruments.map(({ periods, streams, ...instrument }) => ({
      ...instrument,
      daily_coverage: dailyCoverage(periods, coverage.start_ns, coverage.end_ns),
      period_summary: { count: periods.length, start: periods[0]?.start ?? null, end: periods.at(-1)?.end ?? null },
    })),
  }));
  const daily_dates = [];
  for (let day = Math.floor(coverage.start_ns / DAY_NS) * DAY_NS; day < coverage.end_ns; day += DAY_NS) {
    daily_dates.push(nsToIso(day).slice(0, 10));
  }
  return { ...coverage, ...totals, daily_dates, exchange_count: exchanges.length, exchanges };
}

function buildSegmentDbConfigFromEnv(env) {
  const databaseUrl = pickEnv(env, ["DATABASE_URL"]);
  if (!databaseUrl) {
    const error = new Error("missing environment variable: DATABASE_URL");
    error.statusCode = 500;
    error.publicMessage = error.message;
    throw error;
  }
  const tableName =
    pickEnv(env, ["MARKET_DATA_SEGMENTS_TABLE", "MARKET_DATA_SEGMENTS_TABLE_NAME"]) ||
    DEFAULT_SEGMENTS_TABLE;
  return {
    databaseUrl,
    tableName: quoteTableName(tableName),
    sourceLabel: `${tableName} metadata catalog`,
  };
}

function buildCatalogConfigFromEnv(env, { colo = defaultColo(env) } = {}) {
  requireColo(colo);
  const endpoint = pickEnv(env, [
    "MARKET_DATA_S3_ENDPOINT",
    "HETZNER_S3_ENDPOINT",
    "S3_ENDPOINT",
    "AWS_ENDPOINT_URL_S3",
    "AWS_ENDPOINT_URL",
  ]);
  const accessKeyId = pickEnv(env, [
    "MARKET_DATA_S3_ACCESS_KEY_ID",
    "HETZNER_S3_ACCESS_KEY_ID",
    "S3_ACCESS_KEY_ID",
    "AWS_ACCESS_KEY_ID",
  ]);
  const secretAccessKey = pickEnv(env, [
    "MARKET_DATA_S3_SECRET_ACCESS_KEY",
    "HETZNER_S3_SECRET_ACCESS_KEY",
    "S3_SECRET_ACCESS_KEY",
    "AWS_SECRET_ACCESS_KEY",
  ]);
  const bucket = pickEnv(env, [
    "MARKET_DATA_S3_BUCKET",
    "MARKET_DATA_BUCKET",
    "HETZNER_S3_BUCKET",
    "S3_BUCKET",
  ]);

  const missing = [];
  if (!endpoint) missing.push("MARKET_DATA_S3_ENDPOINT");
  if (!accessKeyId) missing.push("MARKET_DATA_S3_ACCESS_KEY_ID");
  if (!secretAccessKey) missing.push("MARKET_DATA_S3_SECRET_ACCESS_KEY");
  if (missing.length > 0) {
    const error = new Error(`missing Vercel environment variables: ${missing.join(", ")}`);
    error.statusCode = 500;
    error.publicMessage = error.message;
    throw error;
  }

  const region = pickEnv(env, ["MARKET_DATA_S3_REGION", "HETZNER_S3_REGION", "S3_REGION", "AWS_REGION"]) || DEFAULT_REGION;
  const catalogPrefix = `${colo}/${CATALOG_PREFIX}`;
  const forcePathStyle = parseBoolean(
    pickEnv(env, ["MARKET_DATA_S3_FORCE_PATH_STYLE", "S3_FORCE_PATH_STYLE"]),
  );
  const endpointUrl = normalizeEndpoint(endpoint, bucket, forcePathStyle);

  return {
    endpointUrl,
    accessKeyId,
    secretAccessKey,
    bucket: bucket || "",
    region,
    catalogPrefix,
    forcePathStyle,
    sourceLabel: sourceLabel(endpointUrl, bucket || "", catalogPrefix),
  };
}

function pickEnv(env, names) {
  for (const name of names) {
    if (typeof env[name] === "string" && env[name].trim() !== "") {
      return env[name].trim();
    }
  }
  return "";
}

function parseBoolean(value) {
  if (!value) return false;
  return ["1", "true", "yes", "on"].includes(value.trim().toLowerCase());
}

function normalizeEndpoint(endpoint, bucket, forcePathStyle) {
  let raw = endpoint.trim().replace(/\/+$/g, "");
  if (!/^https?:\/\//i.test(raw)) {
    raw = `https://${raw}`;
  }
  const url = new URL(raw);
  if (bucket && !forcePathStyle && !url.hostname.startsWith(`${bucket}.`)) {
    url.hostname = `${bucket}.${url.hostname}`;
  }
  url.pathname = url.pathname.replace(/\/+$/g, "");
  url.search = "";
  return url.toString().replace(/\/+$/g, "");
}

function sourceLabel(endpointUrl, bucket, catalogPrefix) {
  const url = new URL(endpointUrl);
  if (bucket && !url.hostname.startsWith(`${bucket}.`)) {
    return `s3://${bucket}/${catalogPrefix}`;
  }
  return `${url.hostname}/${catalogPrefix}`;
}

async function loadCoverageFromBucket(config, startNs, endNs, fetchImpl, { exchanges = null, refresh = false } = {}) {
  if (typeof fetchImpl !== "function") {
    throw new Error("global fetch is unavailable in this runtime");
  }

  if (refresh) invalidateCatalogCache(fetchImpl, catalogCacheKey(config, ""));
  const keys = await listManifestKeys(config, startNs, endNs, fetchImpl);
  const instruments = new Map();
  for (const key of keys) {
    const [exchange, raw_id] = key.slice(config.catalogPrefix.length + 1).split("/");
    instruments.set(canonicalInstrumentId(`${exchange}.${raw_id}`), {
      exchange: canonicalVenue(exchange),
      raw_id,
    });
  }
  const selectedKeys = exchanges === null ? keys : keys.filter(key =>
    exchanges.includes(key.slice(config.catalogPrefix.length + 1).split("/")[0].toUpperCase()));
  const warnings = [];
  const manifests = (
    await mapLimit(selectedKeys, 8, async (key) => {
      try {
        return await cachedCatalogValue(fetchImpl, catalogCacheKey(config, key), 300_000,
          async () => JSON.parse(await getObjectText(config, key, fetchImpl)));
      } catch (error) {
        warnings.push(`failed to read ${key}: ${error.message}`);
        return null;
      }
    })
  ).filter(Boolean);

  const coverage = scanCatalogManifests({
    sourceLabel: config.sourceLabel,
    manifests,
    startNs,
    endNs,
    generatedAtNs: Date.now() * 1_000_000,
  });
  coverage.available_instruments = [...instruments.values()];
  coverage.warnings.push(...warnings);
  return coverage;
}

// Every (colo, exchange, instrument, stream) ever recorded. Each step seeks
// past the previous one in the index, so the cost grows with the number of
// streams and not with the number of segments.
function streamsSql(tableName) {
  const key = "colo, exchange, instrument_id, stream";
  return `RECURSIVE streams AS (
      (SELECT ${key} FROM ${tableName} ORDER BY ${key} LIMIT 1)
      UNION ALL
      SELECT following.* FROM streams s
      CROSS JOIN LATERAL (
        SELECT ${key} FROM ${tableName} t
        WHERE (t.colo, t.exchange, t.instrument_id, t.stream)
            > (s.colo, s.exchange, s.instrument_id, s.stream)
        ORDER BY ${key} LIMIT 1
      ) following
    )`;
}

// Every colo with a stream the dashboard shows, whatever the date range.
async function sendColos(res, query, tableName) {
  const rows = await query(`
    WITH ${streamsSql(tableName)}
    SELECT DISTINCT colo FROM streams WHERE ${SHOWN_STREAM} ORDER BY colo`);
  const colos = rows.map(row => row.colo).filter(name => typeof name === "string" && COLO_NAME.test(name));
  sendJson(res, 200, { colos }, { "Cache-Control": "public, max-age=600, s-maxage=600" });
}

async function createNeonQuery(databaseUrl) {
  const { neon } = await import("@neondatabase/serverless");
  const sql = neon(databaseUrl, { fullResults: true });
  return async (queryText, params = []) => {
    const result = await sql.query(queryText, params);
    return result.rows || result;
  };
}

// Loads a summary's periods by default: each stream's contiguous segments
// merged in the database, with their file count and size, so the rows sent
// here do not grow with the range. `detail` loads every segment instead,
// after counting them.
async function loadCoverageFromDatabase({
  query, tableName, sourceLabel, colo, startNs, endNs, exchanges = null, detail = false,
  maxRows = detail ? MAX_DETAIL_ROWS : MAX_PERIOD_ROWS,
}) {
  requireColo(colo);
  const where = `WHERE colo = $3
       AND segment_start_ns < $1
       AND segment_end_ns > $2
       AND status IN ${LOADED_STATUSES}
       AND ${SHOWN_STREAM}
       ${exchanges === null ? "" : "AND upper(exchange) = ANY($4::text[])"}`;
  const params = [String(endNs), String(startNs), colo, ...(exchanges === null ? [] : [exchanges])];
  // Every market in the range, whatever the exchange filter, for the
  // filters; null when there are more than the list holds.
  const options = async () => {
    const rows = await query(
      `SELECT DISTINCT exchange, venue_symbol FROM ${tableName}
       WHERE colo = $3 AND segment_start_ns < $1 AND segment_end_ns > $2 AND status IN ${LOADED_STATUSES}
         AND ${SHOWN_STREAM}
       ORDER BY exchange, venue_symbol
       LIMIT ${MAX_OPTION_ROWS + 1}`,
      [String(endNs), String(startNs), colo],
    );
    return rows.length > MAX_OPTION_ROWS ? null : availableInstruments(rows);
  };
  const tooLarge = async (message, { withOptions }) => {
    const error = badRequest(message);
    // A refused summary still lists the markets, so the page's filters can
    // narrow the range, at the cost of one bounded query. A refused detail
    // request gets none: it costs one count, and summary=1 lists them.
    if (withOptions) {
      const available = await options();
      if (available) error.publicPayload = { available_instruments: available };
    }
    return error;
  };

  if (detail) {
    // Counted before any segment is fetched, so a refused request costs one
    // bounded count rather than the rows themselves.
    const [{ count }] = await query(
      `SELECT count(*) AS count FROM (SELECT 1 FROM ${tableName} ${where} LIMIT ${maxRows + 1}) bounded`,
      params,
    );
    if (Number(count) > maxRows) {
      throw await tooLarge(
        "This range has too many segments to list. Use summary=1 or select fewer days or exchanges.",
        { withOptions: false },
      );
    }
  }
  const rows = await query(detail
    ? `SELECT exchange, instrument_id, venue_symbol, stream, object_key,
          segment_start_ns, segment_end_ns, byte_size
       FROM ${tableName}
       ${where}
       ORDER BY exchange, instrument_id, stream, segment_start_ns
       LIMIT ${maxRows + 1}`
    : `WITH segments AS (
         SELECT exchange, instrument_id, venue_symbol, stream, segment_start_ns, segment_end_ns, byte_size,
           max(segment_end_ns) OVER (
             PARTITION BY exchange, instrument_id, stream
             ORDER BY segment_start_ns, segment_end_ns
             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS previous_end
         FROM ${tableName}
         ${where}
       ), periods AS (
         SELECT *, sum(CASE WHEN previous_end IS NULL OR segment_start_ns > previous_end THEN 1 ELSE 0 END) OVER (
             PARTITION BY exchange, instrument_id, stream
             ORDER BY segment_start_ns, segment_end_ns
             ROWS UNBOUNDED PRECEDING
           ) AS period
         FROM segments
       )
       SELECT exchange, instrument_id, min(venue_symbol) AS venue_symbol,
         array_agg(DISTINCT venue_symbol) AS venue_symbols, stream,
         min(segment_start_ns) AS segment_start_ns, max(segment_end_ns) AS segment_end_ns,
         count(*) AS file_count, sum(byte_size) AS byte_size
       FROM periods
       GROUP BY exchange, instrument_id, stream, period
       ORDER BY exchange, instrument_id, stream, segment_start_ns
       LIMIT ${maxRows + 1}`,
    params,
  );
  if (rows.length > maxRows) {
    throw await tooLarge(
      detail
        ? "This range has too many segments to list. Use summary=1 or select fewer days or exchanges."
        : "This range has too many recording gaps to load. Select fewer days or exchanges.",
      { withOptions: !detail },
    );
  }
  const coverage = scanCatalogRows({
    sourceLabel,
    rows,
    startNs,
    endNs,
    generatedAtNs: Date.now() * 1_000_000,
  });
  coverage.colo = colo;
  // Unfiltered, the rows already name every market, each period with all
  // its venue symbols; filtered, the other exchanges' markets need a query.
  const available = exchanges === null ? availableInstruments(rows) : await options();
  if (available) {
    coverage.available_instruments = available;
  } else {
    coverage.warnings.push("Too many markets in this range to list in the filters.");
  }
  return coverage;
}

function availableInstruments(rows) {
  return [...new Map(rows.flatMap(row => (row.venue_symbols || [row.venue_symbol]).map(symbol => [
    canonicalInstrumentId(`${String(row.exchange).toUpperCase()}.${symbol}`),
    { exchange: canonicalVenue(String(row.exchange).toUpperCase()), raw_id: symbol },
  ]))).values()];
}

function catalogCacheKey(config, suffix) {
  // A changed credential must not reuse a previous credential's cached response.
  const scope = crypto.createHash("sha256").update(JSON.stringify(config)).digest("hex");
  return `${scope}:${suffix}`;
}

async function listManifestKeys(config, startNs, endNs, fetchImpl) {
  const keys = await cachedCatalogValue(fetchImpl, catalogCacheKey(config, "listing"), 60_000,
    () => listAllManifestKeys(config, fetchImpl));
  return keys.filter(key => manifestKeyOverlapsRange(key, startNs, endNs));
}

async function listAllManifestKeys(config, fetchImpl) {
  const keys = [];
  let continuationToken = "";
  do {
    const url = s3Url(config, "", {
      "list-type": "2",
      prefix: `${config.catalogPrefix}/`,
      ...(continuationToken ? { "continuation-token": continuationToken } : {}),
    });
    const response = await signedFetch(config, url, fetchImpl);
    const parsed = parseListObjectsXml(await response.text());
    for (const key of parsed.keys) {
      if (key.endsWith("/manifest.json")) {
        keys.push(key);
      }
    }
    continuationToken = parsed.nextContinuationToken || "";
  } while (continuationToken);
  return keys;
}

async function getObjectText(config, key, fetchImpl) {
  const response = await signedFetch(config, s3Url(config, key), fetchImpl);
  return response.text();
}

async function signedFetch(config, url, fetchImpl) {
  const headers = signS3Request({
    method: "GET",
    url,
    accessKeyId: config.accessKeyId,
    secretAccessKey: config.secretAccessKey,
    region: config.region,
  });
  const response = await fetchImpl(url, { method: "GET", headers });
  if (!response.ok) {
    const body = await response.text().catch(() => "");
    throw new Error(`S3 request failed with HTTP ${response.status}: ${body.slice(0, 300)}`);
  }
  return response;
}

function s3Url(config, key, query = {}) {
  const url = new URL(config.endpointUrl);
  const pathParts = [];
  if (config.forcePathStyle && config.bucket) {
    pathParts.push(config.bucket);
  }
  if (key) {
    pathParts.push(...String(key).split("/").filter(Boolean));
  }
  url.pathname = `/${pathParts.map(encodeURIComponent).join("/")}`;
  url.search = "";
  for (const [name, value] of Object.entries(query)) {
    if (value !== undefined && value !== null && String(value) !== "") {
      url.searchParams.set(name, String(value));
    }
  }
  return url;
}

function signS3Request({ method, url, accessKeyId, secretAccessKey, region }) {
  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const payloadHash = sha256Hex("");
  const headers = {
    host: url.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
  };
  const signedHeaders = Object.keys(headers).sort().join(";");
  const canonicalHeaders = Object.keys(headers)
    .sort()
    .map((name) => `${name}:${headers[name]}\n`)
    .join("");
  const canonicalRequest = [
    method,
    canonicalUri(url.pathname),
    canonicalQuery(url.searchParams),
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");
  const credentialScope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join("\n");
  const signingKey = getSignatureKey(secretAccessKey, dateStamp, region, "s3");
  const signature = hmacHex(signingKey, stringToSign);
  return {
    ...headers,
    Authorization:
      `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${credentialScope}, ` +
      `SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
}

function canonicalUri(pathname) {
  const path = pathname || "/";
  return path
    .split("/")
    .map((segment) => encodeRfc3986(decodeURIComponent(segment)))
    .join("/");
}

function canonicalQuery(searchParams) {
  const entries = [];
  searchParams.forEach((value, key) => entries.push([key, value]));
  entries.sort((a, b) => (a[0] === b[0] ? a[1].localeCompare(b[1]) : a[0].localeCompare(b[0])));
  return entries.map(([key, value]) => `${encodeRfc3986(key)}=${encodeRfc3986(value)}`).join("&");
}

function encodeRfc3986(value) {
  return encodeURIComponent(value).replace(/[!'()*]/g, (char) =>
    `%${char.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function sha256Hex(value) {
  return crypto.createHash("sha256").update(value, "utf8").digest("hex");
}

function hmac(key, value) {
  return crypto.createHmac("sha256", key).update(value, "utf8").digest();
}

function hmacHex(key, value) {
  return crypto.createHmac("sha256", key).update(value, "utf8").digest("hex");
}

function getSignatureKey(secretAccessKey, dateStamp, region, service) {
  const kDate = hmac(`AWS4${secretAccessKey}`, dateStamp);
  const kRegion = hmac(kDate, region);
  const kService = hmac(kRegion, service);
  return hmac(kService, "aws4_request");
}

function parseListObjectsXml(xml) {
  return {
    keys: xmlTagValues(xml, "Key"),
    nextContinuationToken: xmlTagValues(xml, "NextContinuationToken")[0] || "",
  };
}

function xmlTagValues(xml, tagName) {
  const values = [];
  const pattern = new RegExp(`<${tagName}>([\\s\\S]*?)</${tagName}>`, "g");
  let match;
  while ((match = pattern.exec(xml))) {
    values.push(decodeXml(match[1]));
  }
  return values;
}

function decodeXml(value) {
  return value
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, "\"")
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&");
}

function scanCatalogManifests({ sourceLabel, manifests, startNs, endNs, generatedAtNs }) {
  const exchangeBuilders = new Map();
  for (const manifest of manifests) {
    const exchangeName = String(manifest.exchange || "").toUpperCase();
    const instrument = String(manifest.instrument || "");
    if (!exchangeName || !instrument) continue;
    const instrumentId = String(manifest.instrument_id || `${exchangeName}.${instrument}`);
    const rawId = instrument;

    for (const segment of Array.isArray(manifest.segments) ? manifest.segments : []) {
      if (!segment || !segment.closed || segment.end_ns == null) continue;
      const segmentStart = Number(segment.start_ns);
      const segmentEnd = Number(segment.end_ns);
      if (!Number.isFinite(segmentStart) || !Number.isFinite(segmentEnd)) continue;
      if (segmentStart >= endNs || segmentEnd <= startNs) continue;
      addSegment(exchangeBuilders, {
        exchangeName,
        instrumentId,
        rawId,
        streamName: String(segment.source_stream || "events"),
        startNs: Math.max(segmentStart, startNs),
        endNs: Math.min(segmentEnd, endNs),
        file: String(segment.path || ""),
        dataSizeBytes: Number(segment.byte_size || 0),
        precise: true,
      });
    }
  }
  return finishCoverage(exchangeBuilders, sourceLabel, startNs, endNs, generatedAtNs);
}

function scanCatalogRows({ sourceLabel, rows, startNs, endNs, generatedAtNs }) {
  const exchangeBuilders = new Map();
  for (const row of rows || []) {
    const exchangeName = String(row.exchange || "").toUpperCase();
    const instrumentId = String(row.instrument_id || "");
    const segmentStart = Number(row.segment_start_ns);
    const segmentEnd = Number(row.segment_end_ns);
    if (!exchangeName || !instrumentId) continue;
    if (!Number.isFinite(segmentStart) || !Number.isFinite(segmentEnd)) continue;
    if (segmentStart >= endNs || segmentEnd <= startNs) continue;
    addSegment(exchangeBuilders, {
      exchangeName,
      instrumentId,
      rawId: String(row.venue_symbol || instrumentId.split(".").slice(1).join(".")),
      streamName: String(row.stream || "events"),
      startNs: Math.max(segmentStart, startNs),
      endNs: Math.min(segmentEnd, endNs),
      file: String(row.object_key || ""),
      dataSizeBytes: Number(row.byte_size || 0),
      // A summary row is a period of merged segments and counts them.
      ...(row.file_count === undefined ? {} : { fileCount: Number(row.file_count) }),
      precise: true,
    });
  }
  return finishCoverage(exchangeBuilders, sourceLabel, startNs, endNs, generatedAtNs);
}

function addSegment(exchangeBuilders, rawSegment) {
  // Rows and catalog paths keep a renamed venue's old name; show the current one.
  const segment = {
    ...rawSegment,
    exchangeName: canonicalVenue(rawSegment.exchangeName),
    instrumentId: canonicalInstrumentId(rawSegment.instrumentId),
  };
  if (!exchangeBuilders.has(segment.exchangeName)) {
    exchangeBuilders.set(segment.exchangeName, { instruments: new Map() });
  }
  const exchange = exchangeBuilders.get(segment.exchangeName);
  if (!exchange.instruments.has(segment.instrumentId)) {
    exchange.instruments.set(segment.instrumentId, {
      raw_id: segment.rawId,
      streams: new Map(),
    });
  }
  const instrument = exchange.instruments.get(segment.instrumentId);
  if (!instrument.streams.has(segment.streamName)) {
    instrument.streams.set(segment.streamName, { segments: [] });
  }
  instrument.streams.get(segment.streamName).segments.push({
    start_ns: segment.startNs,
    end_ns: segment.endNs,
    start: nsToIso(segment.startNs),
    end: nsToIso(segment.endNs),
    file: segment.file,
    data_size_bytes: segment.dataSizeBytes,
    ...(segment.fileCount === undefined ? {} : { file_count: segment.fileCount }),
    precise: segment.precise,
  });
}

function finishCoverage(exchangeBuilders, sourceLabel, startNs, endNs, generatedAtNs) {
  const exchanges = [];
  const totalPeriods = [];
  let totalFiles = 0;
  let totalBytes = 0;

  for (const [exchangeName, exchangeBuilder] of sortedEntries(exchangeBuilders)) {
    const instruments = [];
    const exchangePeriods = [];
    let exchangeFiles = 0;
    let exchangeBytes = 0;

    for (const [instrumentId, instrumentBuilder] of sortedEntries(exchangeBuilder.instruments)) {
      const streams = [];
      const instrumentPeriods = [];
      let instrumentFiles = 0;
      let instrumentBytes = 0;

      for (const [streamName, streamBuilder] of sortedEntries(instrumentBuilder.streams)) {
        const segments = streamBuilder.segments
          .slice()
          .sort((a, b) => a.start_ns - b.start_ns || a.end_ns - b.end_ns || a.file.localeCompare(b.file));
        const streamPeriods = mergePeriods(segments.map((segment) => [segment.start_ns, segment.end_ns]));
        const streamFiles = segments.reduce((sum, segment) => sum + (segment.file_count ?? 1), 0);
        const streamBytes = segments.reduce((sum, segment) => sum + segment.data_size_bytes, 0);
        const streamCovered = coveredNs(streamPeriods);
        streams.push({
          name: streamName,
          file_count: streamFiles,
          data_size_bytes: streamBytes,
          covered_ns: streamCovered,
          coverage_pct: coveragePct(streamCovered, startNs, endNs),
          periods: streamPeriods.map(([start, end]) => periodPayload(start, end)),
          segments,
        });
        instrumentPeriods.push(...streamPeriods);
        instrumentFiles += streamFiles;
        instrumentBytes += streamBytes;
      }

      const mergedInstrumentPeriods = mergePeriods(instrumentPeriods);
      const instrumentCovered = coveredNs(mergedInstrumentPeriods);
      instruments.push({
        id: instrumentId,
        raw_id: instrumentBuilder.raw_id,
        file_count: instrumentFiles,
        data_size_bytes: instrumentBytes,
        covered_ns: instrumentCovered,
        coverage_pct: coveragePct(instrumentCovered, startNs, endNs),
        periods: mergedInstrumentPeriods.map(([start, end]) => periodPayload(start, end)),
        streams,
      });
      exchangePeriods.push(...mergedInstrumentPeriods);
      exchangeFiles += instrumentFiles;
      exchangeBytes += instrumentBytes;
    }

    const mergedExchangePeriods = mergePeriods(exchangePeriods);
    const exchangeCovered = coveredNs(mergedExchangePeriods);
    exchanges.push({
      name: exchangeName,
      instrument_count: instruments.length,
      file_count: exchangeFiles,
      data_size_bytes: exchangeBytes,
      covered_ns: exchangeCovered,
      coverage_pct: coveragePct(exchangeCovered, startNs, endNs),
      instruments,
    });
    totalPeriods.push(...mergedExchangePeriods);
    totalFiles += exchangeFiles;
    totalBytes += exchangeBytes;
  }

  const mergedTotalPeriods = mergePeriods(totalPeriods);
  const totalCovered = coveredNs(mergedTotalPeriods);
  return {
    market_data_root: sourceLabel,
    generated_at_ns: generatedAtNs,
    generated_at: nsToIso(generatedAtNs),
    start_ns: startNs,
    end_ns: endNs,
    start: nsToIso(startNs),
    end: nsToIso(endNs),
    window_policy:
      "object-store manifests use closed segment start/end times; local active files are not counted",
    exchange_count: exchanges.length,
    instrument_count: exchanges.reduce((sum, exchange) => sum + exchange.instrument_count, 0),
    file_count: totalFiles,
    data_size_bytes: totalBytes,
    covered_ns: totalCovered,
    coverage_pct: coveragePct(totalCovered, startNs, endNs),
    exchanges,
    warnings: [],
  };
}

function sortedEntries(map) {
  return [...map.entries()].sort((a, b) => a[0].localeCompare(b[0]));
}

function mergePeriods(periods) {
  const sorted = periods
    .filter(([start, end]) => Number.isFinite(start) && Number.isFinite(end) && start < end)
    .sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const merged = [];
  for (const [start, end] of sorted) {
    const previous = merged[merged.length - 1];
    if (!previous || start > previous[1]) {
      merged.push([start, end]);
    } else if (end > previous[1]) {
      previous[1] = end;
    }
  }
  return merged;
}

function coveredNs(periods) {
  return periods.reduce((sum, [start, end]) => sum + (end - start), 0);
}

function coveragePct(covered, startNs, endNs) {
  const range = endNs - startNs;
  return range > 0 ? (covered / range) * 100 : 0;
}

function periodPayload(start, end) {
  return {
    start_ns: start,
    end_ns: end,
    start: nsToIso(start),
    end: nsToIso(end),
  };
}

function parseIsoToNs(value) {
  const ms = Date.parse(value || "");
  if (!Number.isFinite(ms)) {
    const error = new Error(`invalid timestamp: ${value}`);
    error.statusCode = 400;
    error.publicMessage = `invalid timestamp: ${value}`;
    throw error;
  }
  return ms * 1_000_000;
}

function quoteTableName(tableName) {
  if (!TABLE_RE.test(tableName)) {
    throw new Error("MARKET_DATA_SEGMENTS_TABLE must be TABLE or SCHEMA.TABLE");
  }
  return tableName
    .split(".")
    .map((part) => `"${part}"`)
    .join(".");
}

function nsToIso(ns) {
  return new Date(Math.floor(ns / 1_000_000)).toISOString().replace(".000Z", "Z");
}

function manifestKeyOverlapsRange(key, startNs, endNs) {
  const match = String(key).match(/(\d{4}-\d{2}-\d{2})\/manifest\.json$/);
  if (!match) return false;
  const dayStartNs = Date.parse(`${match[1]}T00:00:00Z`) * 1_000_000;
  if (!Number.isFinite(dayStartNs)) return false;
  const dayEndNs = dayStartNs + DAY_NS;
  return dayStartNs < endNs && dayEndNs > startNs;
}

async function mapLimit(values, limit, mapper) {
  const results = new Array(values.length);
  let next = 0;
  async function worker() {
    while (next < values.length) {
      const index = next;
      next += 1;
      results[index] = await mapper(values[index], index);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, values.length) }, worker));
  return results;
}

function sendJson(res, status, payload, headers = {}) {
  res.statusCode = status;
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.setHeader("Access-Control-Allow-Origin", "*");
  for (const [name, value] of Object.entries(headers)) {
    res.setHeader(name, value);
  }
  res.end(JSON.stringify(payload));
}

module.exports = {
  DAY_NS,
  LOADED_STATUSES,
  SHOWN_STREAM,
  badRequest,
  createNeonQuery,
  dailyCoverage,
  mergePeriods,
  sendError,
  sendJson,
  streamsSql,
  requireColo,
  defaultColo,
  MAX_RANGE_DAYS,
  summarizeCoverage,
  buildCatalogConfigFromEnv,
  buildSegmentDbConfigFromEnv,
  coverageHandler,
  sendColos,
  loadCoverageFromDatabase,
  loadCoverageFromBucket,
  manifestKeyOverlapsRange,
  nsToIso,
  parseIsoToNs,
  parseListObjectsXml,
  s3Url,
  scanCatalogRows,
  scanCatalogManifests,
  signS3Request,
};
