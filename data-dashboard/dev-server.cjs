"use strict";

const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const handlers = {
  "/api/coverage": require("./api/coverage"),
  "/api/instruments": require("./api/instruments"),
  "/api/hourly-stats": require("./api/hourly-stats"),
};
const pages = {
  "/": "index.html",
  "/coverage": "coverage.html",
  "/index.html": "index.html",
  "/coverage.html": "coverage.html",
  "/instrument": "instrument.html",
  "/instrument.html": "instrument.html",
  "/stats": "stats.html",
  "/stats.html": "stats.html",
  "/instrument-family.js": "instrument-family.js",
  "/stats-instruments.js": "stats-instruments.js",
  "/stats-table.js": "stats-table.js",
  "/stats-charts.js": "stats-charts.js",
  "/filter-menu.js": "filter-menu.js",
  "/instruments-table.js": "instruments-table.js",
  "/instruments.css": "instruments.css",
  "/theme.css": "theme.css",
  "/theme-toggle.js": "theme-toggle.js",
};
for (const file of fs.readdirSync(path.join(__dirname, "fonts"))) {
  if (/\.(woff2|ttf)$/.test(file)) pages[`/fonts/${file}`] = `fonts/${file}`;
}
const types = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".woff2": "font/woff2",
  ".ttf": "font/ttf",
};
const port = Number(process.env.PORT || 8789);
http.createServer((req, res) => {
  const pathname = new URL(req.url, "http://localhost").pathname;
  if (Object.hasOwn(handlers, pathname)) return handlers[pathname](req, res);
  if (!Object.hasOwn(pages, pathname)) {
    res.writeHead(404);
    return res.end("Not found");
  }
  const file = pages[pathname];
  res.setHeader("Content-Type", types[path.extname(file)]);
  res.setHeader("Cache-Control", "no-store");
  const stream = fs.createReadStream(path.join(__dirname, file));
  stream.on("error", () => { res.statusCode = 500; res.end("Cannot read page"); });
  stream.pipe(res);
}).listen(port, "127.0.0.1", () => {
  console.log(`Dashboard: http://127.0.0.1:${port}`);
});
