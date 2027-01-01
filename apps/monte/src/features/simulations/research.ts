import type { SimulationCase } from "../../lib/types.ts";
import type { ImportedRun } from "./importResults.ts";
import { text, type RecordValue } from "./resultValidation.ts";

export const PHASES = {
  training: "Training", validation: "Validation", out_of_sample: "Out of sample", unspecified: "Unspecified",
};
export type Phase = keyof typeof PHASES;

export function replayUtc(ns: string) {
  const seconds = new Date(Number(BigInt(ns) / 1_000_000n)).toISOString().slice(0, 19).replace("T", " ");
  const fraction = ns.padStart(9, "0").slice(-9).replace(/0+$/, "");
  return fraction ? `${seconds}.${fraction}` : seconds;
}

export interface Study {
  phase: Phase;
  baseline?: string;
  cutoff?: string;
  recordedAt?: number;
}

export function readStudy(raw: RecordValue, names: string[], start: string, end: string): Study {
  const phase = raw.phase ?? "unspecified";
  if (typeof phase !== "string" || !Object.hasOwn(PHASES, phase)) throw new Error("Unknown research phase.");
  const study: Study = { phase: phase as Phase };
  if (raw.baseline != null) {
    study.baseline = text(raw.baseline, "baseline");
    if (!names.includes(study.baseline)) throw new Error("The baseline must name a case in this batch.");
  }
  if (raw.training_end_ns != null) {
    const cutoff = text(raw.training_end_ns, "training_end_ns", 20);
    if (!/^\d+$/.test(cutoff) || BigInt(cutoff) >= 2n ** 64n) throw new Error("Invalid training cutoff.");
    if ((phase === "validation" || phase === "out_of_sample") && BigInt(start) < BigInt(cutoff)) {
      throw new Error("The evaluation period overlaps training.");
    }
    if (phase === "training" && BigInt(end) > BigInt(cutoff)) throw new Error("Training extends past the declared cutoff.");
    study.cutoff = BigInt(cutoff).toString();
  }
  if (raw.recorded_at != null) {
    const stamp = text(raw.recorded_at, "recorded_at");
    study.recordedAt = Date.parse(stamp);
    if (!Number.isFinite(study.recordedAt) || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(stamp)) {
      throw new Error("Invalid research timestamp.");
    }
  }
  return study;
}

export function baselineOf(cases: SimulationCase[], choice?: string) {
  const declared = cases.filter(sim => sim.replay?.baseline);
  return cases.find(sim => sim.id === choice) ?? (declared.length === 1 ? declared[0] : cases[0]);
}

const deltaFormat = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2, signDisplay: "exceptZero" });
// Under one, decimals are all there is to read.
const smallDelta = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 4, signDisplay: "exceptZero" });

export function deltaText(value: number | null, base: number | null, unit: string) {
  if (value == null || base == null) return null;
  const difference = value - base;
  if (!Number.isFinite(difference)) return null;
  if (Math.abs(difference) <= Number.EPSILON * Math.max(Math.abs(value), Math.abs(base))) return "No change";
  const delta = unit === "pp" ? difference * 100 : difference;
  const formatted = Math.abs(delta) < 1e-7 ? (delta > 0 ? "+" : "") + delta.toExponential(3) : (Math.abs(delta) < 1 ? smallDelta : deltaFormat).format(delta);
  return formatted.replace(/^-/, "−") + (unit ? " " + unit : "");
}

export interface HistoryItem {
  id: string;
  hypothesis: string;
  time: number;
  phase: Phase;
}

export function historyItem(run: ImportedRun): HistoryItem {
  return {
    id: run.id, hypothesis: run.notes.hypothesis?.trim().replace(/\s+/g, " ") ?? "",
    time: run.study?.recordedAt ?? run.savedAt, phase: run.study?.phase ?? "unspecified",
  };
}

export interface HistoryGroup {
  key: string;
  label: string;
  latest: number;
  phases: Set<Phase>;
  ids: string[];
}

export function groupHistory(items: HistoryItem[]) {
  const groups = new Map<string, HistoryGroup>();
  for (const item of [...items].sort((a, b) => b.time - a.time)) {
    const key = item.hypothesis.toLowerCase();
    const group = groups.get(key) ?? {
      key, label: item.hypothesis || "No hypothesis", latest: item.time, phases: new Set<Phase>(), ids: [] as string[],
    };
    group.ids.push(item.id);
    group.phases.add(item.phase);
    groups.set(key, group);
  }
  return [...groups.values()];
}
