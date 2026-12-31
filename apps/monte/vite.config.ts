import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";
import http from "node:http";

// The console and the LiveViewer backend share one origin: the API paths are
// forwarded to the backend, so the browser never needs CORS or credentials.
const backend = process.env.MONTE_BACKEND || "http://127.0.0.1:8787";
const port = Number(process.env.MONTE_PORT || 8790);
const API_PATHS = ["/events", "/state.json", "/strategy-log", "/strategy-history", "/strategy-control", "/healthz", "/simulations"];
// Controls carry the backend's control token, added here and only to a control
// this console's own page sends: the browser never holds it, and a request
// from any other page or program goes on without it. MONTE_CONTROL_TOKEN, for a
// backend started with a fixed token, comes first. Otherwise it is the token a
// loopback backend makes at every start and puts in its own page: read from
// there, as that page does, and read again when the backend refuses it (it
// restarted). Whoever can load that page can read it anyway, so nothing is
// given away and nothing has to be handed out.
const controlToken = (process.env.MONTE_CONTROL_TOKEN || "").trim();
if (/[^\x20-\x7e]/.test(controlToken)) throw new Error("MONTE_CONTROL_TOKEN must be printable ASCII");
const ownOrigins = new Set([`http://127.0.0.1:${port}`, `http://localhost:${port}`]);
let pageToken: string | null = null;
let reading: Promise<void> | null = null;
function readPageToken(): Promise<void> {
  // The backend puts its token only in a page served to a loopback host.
  reading ??= new Promise<void>(done => {
    const request = http.get(new URL("/", backend), { headers: { Host: "127.0.0.1", Accept: "text/html" }, timeout: 3000 }, response => {
      let html = "";
      response.setEncoding("utf8");
      response.on("data", chunk => { if (html.length < 4_000_000) html += chunk; });
      response.on("end", () => {
        const tag = response.statusCode === 200 ? /<meta[^>]*name="live-viewer-control-token"[^>]*>/.exec(html)?.[0] : undefined;
        const token = tag ? /content="([^"]*)"/.exec(tag)?.[1] ?? "" : "";
        pageToken = token && !/[^\x20-\x7e]/.test(token) ? token : null;
        done();
      });
    });
    request.on("timeout", () => request.destroy());
    request.on("error", () => { pageToken = null; done(); });
  }).finally(() => { reading = null; });
  return reading;
}
const withControlToken: ProxyOptions["configure"] = server => {
  // Only a running proxy needs a token. A build must never contact a backend.
  if (!controlToken) void readPageToken();
  server.on("proxyReq", (proxyReq, req) => {
    proxyReq.removeHeader("x-control-token");
    const token = controlToken || pageToken;
    if (token && ownOrigins.has(req.headers.origin ?? "")) proxyReq.setHeader("X-Control-Token", token);
  });
  // Refused: the backend may have restarted with a new token. The console
  // asks again on its own (every 15 s while refused), by then with this one.
  server.on("proxyRes", res => { if (!controlToken && res.statusCode === 403) void readPageToken(); });
};
// A backend that stops cuts its event stream, but the proxy would leave the
// console's side of it open: nothing more would arrive, and nothing would say so.
const withStreamEnd: ProxyOptions["configure"] = server => {
  server.on("proxyRes", (proxyRes, _req, res) => { proxyRes.on("close", () => { if (!res.writableEnded) res.destroy(); }); });
};
// The Host header is passed through unchanged: the backend accepts a request
// whose Origin matches its Host, so a control sent from this page (Origin
// 127.0.0.1:8790) is let through, and one from any other site is still refused.
const proxy: Record<string, ProxyOptions> = Object.fromEntries(API_PATHS.map(path => [path, {
  target: backend,
  changeOrigin: false,
  ...(path === "/strategy-control" ? { configure: withControlToken } : {}),
  ...(path === "/events" ? { configure: withStreamEnd } : {}),
}]));

export default defineConfig({
  plugins: [react()],
  define: {
    __MONTE__: JSON.stringify({
      controlsEnabled: process.env.MONTE_CONTROLS === "1",
      // Placing orders needs a runtime that takes them; off until it does.
      clickTrading: process.env.MONTE_CLICK_TRADING === "1",
      backendLabel: new URL(backend).host,
      backendUrl: process.env.MONTE_BACKEND_URL || "",
    }),
  },
  // The font faces come from the LiveViewer crate, outside this app.
  server: { host: "127.0.0.1", port, strictPort: true, proxy, fs: { allow: [".", "../../crates/live_viewer/src/ui"] } },
  preview: { host: "127.0.0.1", port, strictPort: true, proxy },
});
