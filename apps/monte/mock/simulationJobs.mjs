// Only the local mock serves these routes. The browser selects an existing
// plan by fingerprint. It cannot supply a command, a file path or a spec.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { createInterface } from "node:readline";
import { askCodex, parseResponse, parseTurn, resultContext } from "./simulationAgent.mjs";

const worker = fileURLToPath(new URL("../scripts/simulation-worker.py", import.meta.url));
const root = fileURLToPath(new URL("../../../", import.meta.url));
const messages = {
  2: "Check the plan files, recorded data and simulator installation.",
  3: "The plan changed. Reopen Run simulation to review the current plans.",
  4: "The simulator failed. Check the strategy and recorded data for this window.",
  5: "The local simulator binary is unavailable.",
};

export function runWorker(action, progress, signal, env = process.env, proposal) {
  return new Promise((resolve, reject) => {
    const args = ["-I", "-B", worker, action];
    if (proposal) args.push("--proposal");
    const child = spawn(env.MONTE_SIMULATION_PYTHON || "python3", args, {
      cwd: root, detached: true, stdio: [proposal ? "pipe" : "ignore", "pipe", "pipe"],
      env: { PATH: env.PATH, MONTE_SIMULATION_PLANS: env.MONTE_SIMULATION_PLANS,
        MONTE_STRATEGY_SIMULATION_BINARY: env.MONTE_STRATEGY_SIMULATION_BINARY },
    });
    if (proposal) {
      child.stdin.on("error", () => { /* The exit status reports early worker failures. */ });
      child.stdin.end(JSON.stringify(proposal));
    }
    let failure, escalation;
    const stop = (how = "SIGTERM") => {
      if (!child.pid) return;
      try { process.kill(-child.pid, how); }
      catch (error) { if (error.code !== "ESRCH") child.kill(how); }
    };
    const cancel = () => {
      stop();
      escalation ??= setTimeout(() => stop("SIGKILL"), 2000);
    };
    const shutdown = () => stop("SIGKILL");
    // A worker has its own process group so cancellation also reaches the
    // simulator. Forward terminal shutdown while that group is alive.
    const interrupt = () => process.exit(130);
    const terminate = () => process.exit(143);
    process.once("SIGINT", interrupt);
    process.once("SIGTERM", terminate);
    process.once("exit", shutdown);
    signal.addEventListener("abort", cancel, { once: true });
    if (signal.aborted) cancel();
    const timeout = setTimeout(() => {
      failure = "The runner reached its time limit.";
      cancel();
    }, ["catalog", "sources", "preview"].includes(action) ? 10_000 : 60 * 60_000);
    const chunks = [];
    let size = 0;
    child.stdout.on("data", chunk => {
      size += chunk.length;
      if (size <= 12 * 1024 * 1024) chunks.push(chunk);
      else if (!failure) { failure = "The report is too large."; cancel(); }
    });
    createInterface({ input: child.stderr }).on("line", line => {
      if (line === "running" || line === "publishing") progress(line);
      else if (line.startsWith("MONTE_SIM_WARNING: ")) progress("running", undefined, line.slice(19, 519));
      else if (/^fills \d+$/.test(line)) progress("running", Number(line.slice(6)));
    });
    child.on("error", () => { failure = "Could not start the worker. Check Python 3."; });
    child.once("close", code => {
      process.off("SIGINT", interrupt);
      process.off("SIGTERM", terminate);
      process.off("exit", shutdown);
      signal.removeEventListener("abort", cancel);
      clearTimeout(timeout);
      clearTimeout(escalation);
      if (failure || code !== 0) return reject(new Error(failure || messages[code] || "The worker stopped unexpectedly."));
      try { resolve(JSON.parse(Buffer.concat(chunks).toString())); }
      catch { reject(new Error("The worker returned an unreadable report.")); }
    });
  });
}

const prefix = "/simulations/jobs";
const loopback = /^(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/;

export function createSimulationJobs(execute = runWorker, ask = process.env.MONTE_SIMULATION_AGENT === "codex" ? askCodex : null) {
  const jobs = [];
  const drafts = new Map();
  let thinking = false;
  let ticket = randomUUID();
  let catalog, loading, active;
  const lifetime = new AbortController();
  function snapshot() {
    return { ticket, agent: !!ask, plans: catalog.plans, warning: catalog.warning,
      jobs: jobs.map(({ report, proposal, ...job }) => job) };
  }
  function start(plan, proposal) {
    // A ticket is consumed synchronously, including across windows. Replaying
    // a request after a lost response cannot start a second simulation.
    const job = { id: ticket, plan, proposal, status: "preparing", started: Date.now() };
    ticket = randomUUID();
    jobs.unshift(job);
    if (jobs.length > 5) jobs.pop();
    const controller = new AbortController();
    active = controller;
    const update = (status, fills, warning) => {
      if (controller.signal.aborted) return;
      Object.assign(job, { status, fills });
      if (warning && (job.warnings ??= []).length < 16) job.warnings.push(warning);
    };
    execute(plan.id, update, controller.signal, undefined, proposal).then(report => {
      if (controller.signal.aborted) return;
      job.report = report;
      job.status = "completed";
    }, error => {
      if (!controller.signal.aborted) Object.assign(job, { status: "failed", error: error.message });
    }).finally(() => {
      if (controller.signal.aborted) job.status = "cancelled";
      job.ended = Date.now();
      active = undefined;
    });
  }
  async function converse(req, res, send) {
    if (!ask) return send(404, { error: "The research agent is disabled." });
    if (thinking) return send(409, { error: "The agent is answering another request. Try again shortly." });
    const size = Number(req.headers["content-length"]);
    if (req.headers["content-type"] !== "application/json" || req.headers["transfer-encoding"] ||
        !Number.isSafeInteger(size) || size <= 0 || size > 65536) return send(400, { error: "Invalid request." });
    const stop = new AbortController();
    const signal = AbortSignal.any([lifetime.signal, stop.signal, AbortSignal.timeout(90_000)]);
    res.once("close", () => stop.abort());
    let request;
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      request = parseTurn(Buffer.concat(chunks).toString());
    } catch { return send(400, { error: "Check the message and try again." }); }
    if (thinking || signal.aborted) return send(409, { error: "Try again shortly." });
    const { turns, jobId } = request;
    const job = jobs.find(item => item.id === jobId && item.status === "completed");
    if (jobId !== undefined && !job) return send(409, { error: "This completed run is no longer available." });
    thinking = true;
    try {
      const sources = await execute("sources", () => {}, signal);
      const results = job && resultContext(job);
      const response = await ask({ sources, results, turns }, signal);
      signal.throwIfAborted();
      const { reply, proposal } = parseResponse(response, sources);
      if (!proposal) return send(200, { reply });
      const plan = await execute("preview", () => {}, signal, undefined, proposal);
      signal.throwIfAborted();
      drafts.set(plan.id, { plan, proposal });
      if (drafts.size > 5) drafts.delete(drafts.keys().next().value);
      return send(200, { reply, plan, ticket });
    } catch {
      // Never echo CLI stderr, prompt text or local file paths.
      if (!res.destroyed) return send(503, { error: signal.aborted ? "Request timed out. Try again."
        : "Could not get a valid reply. Check the CLI sign-in and local recording, then retry." });
    } finally { thinking = false; }
  }
  async function handle(req, res, path) {
    const send = (code, body) => {
      res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store", Connection: "close" });
      res.end(JSON.stringify(body));
    };
    const host = req.headers.host ?? "";
    const origin = req.headers.origin;
    const write = req.method === "POST";
    if (!loopback.test(host) || !["127.0.0.1", "::1", "::ffff:127.0.0.1"].includes(req.socket.remoteAddress)
        || req.headers["x-monte-simulation"] !== "1" || ((origin || write) && origin !== "http://" + host)) {
      return send(403, { error: "Use the local console to manage simulations." });
    }
    if (write && path === prefix + "/agent") return converse(req, res, send);
    req.resume();
    if (req.method !== "GET" && !write) return send(405, {});
    if (req.headers["transfer-encoding"] || Number(req.headers["content-length"] ?? 0) !== 0) return send(400, {});
    // Rescan when opening the picker. Polling, cancellation and fetching a
    // finished report must never wait for another scan of the plan files.
    const refresh = !write && path === prefix + "/plans";
    if (!catalog || refresh) {
      try {
        loading ??= execute("catalog", () => {}, lifetime.signal)
          .finally(() => { loading = undefined; });
        catalog = await loading;
      } catch (error) {
        return send(503, { error: error.message });
      }
    }
    if (lifetime.signal.aborted) return send(503, {});
    if (!write && (path === prefix || refresh)) return send(200, snapshot());
    const parts = path.slice(prefix.length + 1).split("/");
    const [id, action, key] = parts;
    if (write && parts.length === 3 && action === "start") {
      const draft = drafts.get(key);
      const plan = draft?.plan ?? catalog.plans.find(item => item.id === key);
      if (!plan) return send(404, { error: "This simulation plan is unavailable." });
      if (!plan.available) return send(409, { error: messages[5] });
      if (active || ticket !== id) return send(409, { error: "The run list changed. Check the latest run before starting again." });
      start(plan, draft?.proposal);
      return send(202, snapshot());
    }
    const job = jobs.find(item => item.id === id);
    if (!job) return send(404, { error: "The run is no longer available." });
    if (write && parts.length === 2 && action === "cancel") {
      if (!active || job !== jobs[0]) return send(409, { error: "The run has already finished." });
      job.status = "cancelling";
      active.abort();
      return send(202, snapshot());
    }
    if (!write && parts.length === 2 && action === "results" && job.status === "completed") {
      return send(200, job.report);
    }
    send(409, { error: "Results are unavailable for this run." });
  }
  return { handle, close() { lifetime.abort(); active?.abort(); } };
}
