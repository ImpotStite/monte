import { simulationJobRequest } from "../../lib/api.ts";
import { COMPARE_LIMIT } from "../../lib/simulations.ts";
import { importResults, type ImportedRun } from "./importResults.ts";
import { PHASES, type Phase } from "./research.ts";

export interface Plan {
  id: string;
  specHash: string;
  demo: boolean;
  available: boolean;
  limitations: string | null;
  title: string;
  hypothesis: string;
  phase: Phase;
  dataset: string | null;
  baseline: string | null;
  parameters: string | null;
  revision: string | null;
  cutoff: string | null;
  cases: string[];
  instruments: string[];
  start: string;
  end: string;
}

export const stages = {
  preparing: "Preparing", running: "Running", publishing: "Writing report",
  cancelling: "Cancelling", completed: "Complete", failed: "Failed", cancelled: "Cancelled",
};

export interface Job {
  id: string;
  plan: Plan;
  status: keyof typeof stages;
  started: number;
  ended?: number;
  fills?: number;
  error?: string;
  /** What the simulator warned about, such as a tick size it had to assume. */
  warnings?: string[];
}

export interface Runner {
  agent: boolean;
  ticket: string;
  warning: string;
  plans: Plan[];
  jobs: Job[];
}

export function running(job?: Job) {
  return !!job && ["preparing", "running", "publishing", "cancelling"].includes(job.status);
}

function validPlan(plan: Plan) {
  const names = (items: string[]) => Array.isArray(items) && items.length && items.every(name => typeof name === "string");
  const digest = /^[0-9a-f]{64}$/;
  return plan && digest.test(plan.id) && digest.test(plan.specHash)
    && typeof plan.title === "string" && typeof plan.demo === "boolean" && typeof plan.available === "boolean"
    && typeof plan.hypothesis === "string" && Object.hasOwn(PHASES, plan.phase)
    && [plan.dataset, plan.parameters, plan.revision, plan.limitations].every(note => note == null || typeof note === "string")
    && (plan.cutoff == null || (/^\d{1,20}$/.test(plan.cutoff) && BigInt(plan.cutoff) < 2n ** 64n))
    && names(plan.cases) && names(plan.instruments) && (plan.baseline == null || plan.cases.includes(plan.baseline))
    && /^\d{1,20}$/.test(plan.start) && /^\d{1,20}$/.test(plan.end)
    && BigInt(plan.start) < BigInt(plan.end) && BigInt(plan.end) < 2n ** 64n;
}

async function request(path: string, method: "GET" | "POST", signal: AbortSignal, body?: string) {
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(), path === "/agent" ? 95_000 : 15_000);
  const abort = () => timeout.abort();
  signal.addEventListener("abort", abort, { once: true });
  try {
    signal.throwIfAborted();
    const response = await simulationJobRequest(path, method, timeout.signal, body);
    const data = await response.json();
    if (!response.ok) throw new Error(typeof data?.error === "string" ? data.error : "Runner unavailable.");
    return data;
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", abort);
  }
}

export interface Answer {
  reply: string;
  plan?: Plan;
  ticket?: string;
}

export async function askAgent(messages: string[], signal: AbortSignal, jobId?: string): Promise<Answer> {
  const body = JSON.stringify({ messages: messages.slice(-9), jobId });
  const result = await request("/agent", "POST", signal, body);
  if (typeof result?.reply !== "string" || !result.reply.trim() || result.reply.length > 1600 ||
      (result.plan != null && (!validPlan(result.plan) || !/^[a-f0-9-]{36}$/.test(result.ticket)))) {
    throw new Error("Unexpected agent response. Try again.");
  }
  return result;
}

export async function fetchRunner(signal: AbortSignal, command?: string): Promise<Runner> {
  const result: Runner = await request(command ?? "", command && command !== "/plans" ? "POST" : "GET", signal);
  const id = /^[a-f0-9-]{36}$/;
  if (!result || typeof result.warning !== "string" || !id.test(result.ticket) || !Array.isArray(result.plans) || !result.plans.length
    || !result.plans.every(validPlan) || !Array.isArray(result.jobs)
    || !result.jobs.every(job => job && id.test(job.id) && Object.hasOwn(stages, job.status)
      && validPlan(job.plan) && Number.isFinite(job.started) && (job.ended == null || Number.isFinite(job.ended))
      && (job.error == null || typeof job.error === "string") && (job.fills == null || Number.isSafeInteger(job.fills))
      && (job.warnings == null || (Array.isArray(job.warnings) && job.warnings.every(warning => typeof warning === "string"))))) {
    throw new Error("Unexpected simulation runner response.");
  }
  return result;
}

export async function readReport(job: Job, signal: AbortSignal) {
  if (job.status !== "completed") throw new Error("The run has no completed report.");
  const report = await request(`/${job.id}/results`, "GET", signal);
  const files = ["simulation.json", "summary.json", "research.json"].map(name => {
    if (typeof report?.[name] !== "string") throw new Error("Incomplete simulation report.");
    return new File([report[name]], name);
  });
  const notes = JSON.parse(report["research.json"]);
  if (!notes?.spec_sha256 || !notes.summary_sha256 || !notes.recorded_at) throw new Error("Missing report fingerprints.");
  const run = await importResults(files);
  const { plan } = job;
  if (run.specHash !== plan.specHash || run.title !== plan.title || run.notes.hypothesis !== plan.hypothesis || run.study?.phase !== plan.phase
      || run.study?.cutoff !== (plan.cutoff ?? undefined) || run.notes.dataset !== plan.dataset?.trim()
      || run.notes.limitations !== plan.limitations?.trim()
      || run.notes.parameters !== plan.parameters?.trim() || run.notes.revision !== plan.revision?.trim()
      || (run.study?.baseline ?? null) !== plan.baseline || run.cases[0].replay?.start !== plan.start
      || run.cases[0].replay?.end !== plan.end || run.cases.length !== plan.cases.length
      || run.cases.some((sim, i) => sim.name !== plan.cases[i])) {
    throw new Error("The report does not match the selected plan.");
  }
  return run;
}

export function comparisonIds(run: ImportedRun) {
  const ids = run.cases.slice(0, COMPARE_LIMIT).map(sim => sim.id);
  const baseline = run.cases.find(sim => sim.replay?.baseline);
  if (baseline && !ids.includes(baseline.id)) ids[ids.length - 1] = baseline.id;
  return ids;
}
