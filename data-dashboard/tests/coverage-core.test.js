"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");

const {
  MAX_RANGE_DAYS,
  defaultColo,
  requireColo,
  buildCatalogConfigFromEnv,
  buildSegmentDbConfigFromEnv,
  coverageHandler,
  sendColos,
  summarizeCoverage,
  loadCoverageFromDatabase,
  manifestKeyOverlapsRange,
  parseListObjectsXml,
  s3Url,
  scanCatalogRows,
  scanCatalogManifests,
} = require("../lib/coverage-core");

test("accepts any colo an installation names, and refuses other names", () => {
  for (const colo of ["fal", "tok", "nyc", "fra2", "singapore"]) assert.equal(requireColo(colo), colo);
  for (const colo of [undefined, "", "f", "NYC", "1ny", "ny-c", "fal/x", "a".repeat(17)]) {
    assert.throws(() => requireColo(colo), /colo must be/);
  }
});

test("shows DATA_DASHBOARD_COLO when the page names no colo, else fal", () => {
  assert.equal(defaultColo({}), "fal");
  assert.equal(defaultColo({ DATA_DASHBOARD_COLO: " nyc " }), "nyc");
  assert.throws(() => defaultColo({ DATA_DASHBOARD_COLO: "NYC" }), /colo must be/);
});

test("builds a virtual-hosted Hetzner S3 config", () => {
  const config = buildCatalogConfigFromEnv({
    MARKET_DATA_S3_ENDPOINT: "https://fsn1.your-objectstorage.com",
    MARKET_DATA_S3_BUCKET: "your-bucket-name",
    MARKET_DATA_S3_ACCESS_KEY_ID: "key",
    MARKET_DATA_S3_SECRET_ACCESS_KEY: "secret",
    MARKET_DATA_S3_REGION: "fsn1",
  });

  assert.equal(config.endpointUrl, "https://your-bucket-name.fsn1.your-objectstorage.com");
  assert.equal(config.catalogPrefix, "fal/catalog/v1");
  assert.equal(config.sourceLabel, "your-bucket-name.fsn1.your-objectstorage.com/fal/catalog/v1");
  assert.equal(
    s3Url(config, "", { "list-type": "2", prefix: "fal/catalog/v1/" }).toString(),
    "https://your-bucket-name.fsn1.your-objectstorage.com/?list-type=2&prefix=fal%2Fcatalog%2Fv1%2F",
  );
});

test("keeps an endpoint that already includes the bucket host", () => {
  const config = buildCatalogConfigFromEnv({
    MARKET_DATA_S3_ENDPOINT: "your-bucket-name.fsn1.your-objectstorage.com",
    MARKET_DATA_S3_BUCKET: "your-bucket-name",
    MARKET_DATA_S3_ACCESS_KEY_ID: "key",
    MARKET_DATA_S3_SECRET_ACCESS_KEY: "secret",
  });

  assert.equal(config.endpointUrl, "https://your-bucket-name.fsn1.your-objectstorage.com");
});

test("builds segment metadata config from the shared dashboard database URL", () => {

  const config = buildSegmentDbConfigFromEnv({
    DATABASE_URL: "postgresql://example",
    MARKET_DATA_SEGMENTS_TABLE: "analytics.market_data_segments",
  });

  assert.equal(config.databaseUrl, "postgresql://example");
  assert.equal(config.tableName, "\"analytics\".\"market_data_segments\"");
  assert.equal(config.sourceLabel, "analytics.market_data_segments metadata catalog");
});

test("requires the shared URL even when legacy sources are configured", () => {
  for (const env of [{}, {
    MARKET_DATA_COVERAGE_SOURCE: "postgres",
    MARKET_DATA_SEGMENTS_DATABASE_URL: "postgresql://segments",
    MARKET_STATS_DATABASE_URL: "postgresql://platform",
    POSTGRES_URL: "postgresql://platform",
  }]) {
    assert.throws(() => buildSegmentDbConfigFromEnv(env), /DATABASE_URL/);
  }
});

test("parses S3 list object XML", () => {
  const parsed = parseListObjectsXml(`
    <ListBucketResult>
      <Contents><Key>catalog/v1/COINBASE/MONUSD/default/2026-06-20/manifest.json</Key></Contents>
      <Contents><Key>catalog/v1/A&amp;B/MON/default/2026-06-20/manifest.json</Key></Contents>
      <NextContinuationToken>token-1</NextContinuationToken>
    </ListBucketResult>
  `);

  assert.deepEqual(parsed.keys, [
    "catalog/v1/COINBASE/MONUSD/default/2026-06-20/manifest.json",
    "catalog/v1/A&B/MON/default/2026-06-20/manifest.json",
  ]);
  assert.equal(parsed.nextContinuationToken, "token-1");
});

test("filters manifest keys by UTC day overlap", () => {
  const startNs = Date.parse("2026-06-20T12:00:00Z") * 1_000_000;
  const endNs = Date.parse("2026-06-21T01:00:00Z") * 1_000_000;

  assert.equal(
    manifestKeyOverlapsRange("catalog/v1/COINBASE/MONUSD/default/2026-06-20/manifest.json", startNs, endNs),
    true,
  );
  assert.equal(
    manifestKeyOverlapsRange("catalog/v1/COINBASE/MONUSD/default/2026-06-21/manifest.json", startNs, endNs),
    true,
  );
  assert.equal(
    manifestKeyOverlapsRange("catalog/v1/COINBASE/MONUSD/default/2026-06-19/manifest.json", startNs, endNs),
    false,
  );
});

test("scans closed catalog segments into coverage response", () => {
  const coverage = scanCatalogManifests({
    sourceLabel: "bucket/catalog/v1",
    startNs: 50,
    endNs: 250,
    generatedAtNs: 300,
    manifests: [
      {
        exchange: "COINBASE",
        instrument: "MONUSD",
        instrument_id: "COINBASE.MONUSD",
        segments: [
          {
            path: "coinbase/events/MON-USD/2026/06/20/100_200.avro",
            source_stream: "events",
            start_ns: 100,
            end_ns: 200,
            closed: true,
            byte_size: 123,
          },
          {
            path: "coinbase/events/MON-USD/2026/06/20/210.avro",
            source_stream: "events",
            start_ns: 210,
            end_ns: null,
            closed: false,
            byte_size: 456,
          },
        ],
      },
    ],
  });

  assert.equal(coverage.market_data_root, "bucket/catalog/v1");
  assert.equal(coverage.exchange_count, 1);
  assert.equal(coverage.instrument_count, 1);
  assert.equal(coverage.file_count, 1);
  assert.equal(coverage.data_size_bytes, 123);
  assert.equal(coverage.covered_ns, 100);
  assert.equal(coverage.coverage_pct, 50);
  assert.equal(coverage.exchanges[0].instruments[0].streams[0].segments[0].file, "coinbase/events/MON-USD/2026/06/20/100_200.avro");
});

test("scans database rows into coverage response", () => {
  const coverage = scanCatalogRows({
    sourceLabel: "market_data_segments metadata catalog",
    colo: "tok",
    startNs: 50,
    endNs: 250,
    generatedAtNs: 300,
    rows: [
      {
        exchange: "coinbase",
        instrument_id: "COINBASE.MONUSD",
        venue_symbol: "MON-USD",
        stream: "events",
        object_key: "tok/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro",
        segment_start_ns: "100",
        segment_end_ns: "200",
        byte_size: "123",
      },
    ],
  });

  assert.equal(coverage.market_data_root, "market_data_segments metadata catalog");
  assert.equal(coverage.file_count, 1);
  assert.equal(coverage.data_size_bytes, 123);
  assert.equal(coverage.coverage_pct, 50);
  assert.equal(coverage.exchanges[0].name, "COINBASE");
  assert.equal(coverage.exchanges[0].instruments[0].raw_id, "MON-USD");
});

test("loads coverage from database with bounded time predicate", async () => {
  let capturedQuery = "";
  let capturedParams = [];
  const coverage = await loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"",
    sourceLabel: "market_data_segments metadata catalog",
    colo: "tok",
    startNs: 50,
    endNs: 250,
    query: async (queryText, params) => {
      capturedQuery = queryText;
      capturedParams = params;
      return [
        {
          exchange: "COINBASE",
          instrument_id: "COINBASE.MONUSD",
          venue_symbol: "MON-USD",
          stream: "events",
          object_key: "tok/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro",
          segment_start_ns: "100",
          segment_end_ns: "200",
          byte_size: "123",
        },
      ];
    },
  });

  assert.match(capturedQuery, /FROM "market_data_segments"/);
  assert.match(capturedQuery, /segment_start_ns < \$1/);
  // Each colo's recordings are a separate copy; coverage shows only one.
  assert.match(capturedQuery, /WHERE colo = \$3/);
  assert.match(capturedQuery, /AND stream <> 'funding'/);
  // A summary reads periods merged in the database, not every segment.
  assert.match(capturedQuery, /GROUP BY exchange, instrument_id, stream, period/);
  assert.doesNotMatch(capturedQuery, /object_key/);
  assert.match(capturedQuery, /LIMIT 100001$/);
  assert.deepEqual(capturedParams, ["250", "50", "tok"]);
  assert.equal(coverage.colo, "tok");
  assert.equal(summarizeCoverage(coverage, []).colo, "tok");
  assert.equal(coverage.file_count, 1);
});

test("a merged period counts the segments it holds", () => {
  const coverage = scanCatalogRows({
    sourceLabel: "segments",
    startNs: 0,
    endNs: 1000,
    generatedAtNs: 0,
    rows: [
      { exchange: "COINBASE", instrument_id: "COINBASE.MONUSD", venue_symbol: "MON-USD", stream: "events",
        segment_start_ns: "0", segment_end_ns: "400", file_count: "4", byte_size: "40" },
      { exchange: "COINBASE", instrument_id: "COINBASE.MONUSD", venue_symbol: "MON-USD", stream: "events",
        segment_start_ns: "600", segment_end_ns: "800", file_count: "2", byte_size: "20" },
    ],
  });
  assert.equal(coverage.file_count, 6);
  assert.equal(coverage.data_size_bytes, 60);
  assert.equal(coverage.covered_ns, 600);
});

const SEGMENT_ROW = {
  exchange: "COINBASE", instrument_id: "COINBASE.MONUSD", venue_symbol: "MON-USD", stream: "events",
  object_key: "k", segment_start_ns: "100", segment_end_ns: "200", byte_size: "1",
};
const OPTION_ROWS = [
  { exchange: "BINANCE", venue_symbol: "BTCUSDT" },
  { exchange: "COINBASE", venue_symbol: "MON-USD" },
];

test("refuses a summary with more periods than it loads, keeping the filter options", async () => {
  const queries = [];
  await assert.rejects(loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"", sourceLabel: "segments", colo: "fal", startNs: 50, endNs: 250, maxRows: 2,
    query: async (queryText) => {
      queries.push(queryText);
      return /DISTINCT exchange, venue_symbol/.test(queryText) ? OPTION_ROWS : [SEGMENT_ROW, SEGMENT_ROW, SEGMENT_ROW];
    },
  }), (error) => {
    assert.equal(error.statusCode, 400);
    assert.match(error.publicMessage, /too many recording gaps/);
    // The page can still offer every exchange to narrow the range by.
    assert.deepEqual(error.publicPayload.available_instruments.map(option => option.exchange), ["BINANCE", "COINBASE"]);
    return true;
  });
  assert.match(queries[0], /LIMIT 3$/);
  assert.match(queries[1], /ORDER BY exchange, venue_symbol\s+LIMIT 10001$/);
});

test("leaves out filter options past the limit rather than reading them all", async () => {
  const many = Array.from({ length: 10_001 }, (_, index) => ({ exchange: "BINANCE", venue_symbol: `S${index}` }));
  const coverage = await loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"", sourceLabel: "segments", colo: "fal", startNs: 50, endNs: 250, exchanges: ["COINBASE"],
    query: async (queryText) => (/DISTINCT exchange, venue_symbol/.test(queryText) ? many : [SEGMENT_ROW]),
  });
  assert.equal(coverage.available_instruments, undefined);
  assert.match(coverage.warnings.join(" "), /Too many markets/);
});

test("lists every venue symbol of a merged period in the filter options", async () => {
  const coverage = await loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"", sourceLabel: "segments", colo: "fal", startNs: 50, endNs: 250,
    query: async () => [{ ...SEGMENT_ROW, venue_symbol: "MON-USD", venue_symbols: ["MON-USD", "MONUSD"] }],
  });
  assert.deepEqual(coverage.available_instruments.map(option => option.raw_id).sort(), ["MON-USD", "MONUSD"]);
});

test("counts a detailed request's segments before fetching any", async () => {
  const queries = [];
  await assert.rejects(loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"", sourceLabel: "segments", colo: "fal", startNs: 50, endNs: 250,
    detail: true, maxRows: 2,
    query: async (queryText) => {
      queries.push(queryText);
      if (/count\(\*\)/.test(queryText)) return [{ count: "3" }];
      // A refused detail request costs its count and nothing more.
      assert.fail(`must not query past the count: ${queryText}`);
    },
  }), (error) => {
    assert.equal(error.statusCode, 400);
    assert.match(error.publicMessage, /Use summary=1/);
    assert.equal(error.publicPayload, undefined);
    return true;
  });
  assert.match(queries[0], /SELECT count\(\*\) AS count FROM \(SELECT 1 FROM "market_data_segments"[\s\S]*LIMIT 3\) bounded/);

  const loaded = await loadCoverageFromDatabase({
    tableName: "\"market_data_segments\"", sourceLabel: "segments", colo: "fal", startNs: 50, endNs: 250, detail: true,
    query: async (queryText) => (/count\(\*\)/.test(queryText) ? [{ count: "1" }] : [SEGMENT_ROW]),
  });
  assert.equal(loaded.exchanges[0].instruments[0].streams[0].segments[0].file, "k");
});

function fakeResponse() {
  return {
    headers: {},
    setHeader(name, value) { this.headers[name] = value; },
    end(body) { this.body = JSON.parse(body); },
  };
}

test("lists valid colos across the whole configured table with ten-minute caching", async () => {
  const res = fakeResponse();
  await sendColos(res, async sql => {
    assert.equal(sql.match(/FROM "custom"\."segments"/g).length, 2);
    // A colo with only funding, such as the funding collector's, is left out.
    assert.match(sql, /SELECT DISTINCT colo FROM streams WHERE stream <> 'funding'/);
    assert.doesNotMatch(sql, /segment_start_ns|segment_end_ns/);
    return ["fra2", "invalid-name", null, "nyc"].map(colo => ({ colo }));
  }, '"custom"."segments"');
  assert.equal(res.statusCode, 200);
  assert.deepEqual(res.body, { colos: ["fra2", "nyc"] });
  assert.equal(res.headers["Cache-Control"], "public, max-age=600, s-maxage=600");
});

test("an empty segment index supplies no placeholder locations", async () => {
  const res = fakeResponse();
  await sendColos(res, async () => [], '"segments"');
  assert.deepEqual(res.body, { colos: [] });
});

async function requestCoverage(url) {
  const res = fakeResponse();
  await coverageHandler({ method: "GET", url, headers: { host: "dashboard.example" } }, res);
  return res;
}

async function withoutDatabaseUrl(run) {
  const saved = process.env.DATABASE_URL;
  delete process.env.DATABASE_URL;
  try {
    return await run();
  } finally {
    if (saved !== undefined) process.env.DATABASE_URL = saved;
  }
}

test("refuses a date range longer than the API serves before querying", async () => {
  // Past the cap the request fails on its range, not on the missing database.
  const res = await withoutDatabaseUrl(() => requestCoverage(
    "/api/coverage?start=2026-01-01T00:00:00Z&end=2026-06-01T00:00:00Z&summary=1"));
  assert.equal(res.statusCode, 400);
  assert.deepEqual(res.body, { error: `Select at most ${MAX_RANGE_DAYS} days.` });

  const before = await withoutDatabaseUrl(() => requestCoverage("/api/coverage?start=1970-01-01"));
  assert.equal(before.statusCode, 400);
});

test("a range the page can pick passes the range check", async () => {
  const start = "2026-01-01T00:00:00Z";
  const end = new Date(Date.parse(start) + MAX_RANGE_DAYS * 86_400_000).toISOString();
  const res = await withoutDatabaseUrl(() => requestCoverage(`/api/coverage?start=${start}&end=${end}`));
  // It gets as far as the database configuration.
  assert.equal(res.statusCode, 500);
});

test("a server error is logged, and the client gets only a generic message", async () => {
  const logged = [];
  const original = console.error;
  console.error = (...args) => logged.push(args);
  try {
    const res = await withoutDatabaseUrl(() => requestCoverage("/api/coverage?start=2026-06-01&end=2026-06-02"));
    assert.equal(res.statusCode, 500);
    assert.deepEqual(res.body, { error: "coverage request failed" });
    assert.equal(logged.length, 1);
    assert.match(String(logged[0][1].message), /DATABASE_URL/);
  } finally {
    console.error = original;
  }
});

test("a client error keeps its message", async () => {
  const res = await requestCoverage("/api/coverage?start=2026-06-02&end=2026-06-01");
  assert.equal(res.statusCode, 400);
  assert.deepEqual(res.body, { error: "start must be before end" });
});
