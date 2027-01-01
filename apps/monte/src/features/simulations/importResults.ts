import type { SimulationCase, SimulationRun } from "../../lib/types.ts";
import { readStudy, type Study } from "./research.ts";
import { resultFiles } from "./resultFiles.ts";
import { object, summary, text, type RecordValue } from "./resultValidation.ts";

export const noteLabels = {
  hypothesis: "Hypothesis", findings: "Findings", limitations: "Limitations",
  dataset: "Dataset", revision: "Revision", parameters: "Parameters",
};
type Notes = Partial<Record<keyof typeof noteLabels, string>>;
export interface ImportedRun extends SimulationRun {
  title: string;
  notes: Notes;
  study?: Study;
  specHash: string;
  savedAt: number;
}

async function hash(content: string | ArrayBuffer): Promise<string> {
  const bytes = await crypto.subtle.digest("SHA-256", typeof content === "string" ? new TextEncoder().encode(content) : content);
  return Array.from(new Uint8Array(bytes), byte => byte.toString(16).padStart(2, "0")).join("");
}

function parse(content: string, name: string) {
  try { return object(JSON.parse(content), name); }
  catch { throw new Error(`Could not read ${name}. Expected a JSON object.`); }
}

// Preserve integer tokens before JSON.parse rounds u64 timestamps. Consume
// complete JSON strings so a path or description cannot introduce a field.
function readSpec(bytes: ArrayBuffer) {
  const json = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  const exact = json.replace(/"(?:[^"\\]|\\.)*"(?:\s*:\s*\d+(?=\s*[,}]))?/g, token =>
    token.replace(/^("(?:start|end|init)_ns"\s*:\s*)(0|[1-9]\d*)$/, '$1"$2"'));
  return parse(exact, "simulation.json");
}

function timestamp(value: unknown): string {
  if (typeof value !== "string" || !/^\d{1,20}$/.test(value) || BigInt(value) >= 2n ** 64n) {
    throw new Error("Invalid simulation time window.");
  }
  return BigInt(value).toString();
}

function outputPath(row: RecordValue) {
  if (row.output == null) return undefined;
  const path = object(row.output, "output").summary_json;
  return path == null ? undefined : text(path, "summary_json", 4096);
}

async function readSummary(file: File) {
  return parse(await file.text(), file.name);
}

async function readOutputs(files: ReturnType<typeof resultFiles>, rows: RecordValue[], names: string[], digest: unknown) {
  const declared = rows.map(outputPath);
  if (declared.some(path => path !== undefined)) {
    if (digest != null) throw new Error("A review digest requires a single summary file.");
    if (!declared.every(path => path !== undefined)) throw new Error("Missing summary_json in a strategy case.");
    return Promise.all(files.declared(declared).map(readSummary));
  }
  // Old specs predate summary_json. Never fall back to an old result if
  // a new run explicitly named its output and failed before writing it.
  if (!files.legacy) throw new Error("Include summary.json or result.json alongside simulation.json.");
  const bytes = await files.legacy.arrayBuffer();
  if (digest != null && digest !== await hash(bytes)) throw new Error("The summary differs from the research report.");
  const raw = parse(new TextDecoder().decode(bytes), files.legacy.name);
  if (rows.length === 1 && raw.strategies == null) return [raw];
  const combined = object(raw.strategies, "strategies");
  if (Object.keys(combined).length !== names.length || names.some(name => !Object.hasOwn(combined, name))) {
    throw new Error("The summary and spec list different cases.");
  }
  return names.map(name => combined[name]);
}

export async function importResults(selection: Iterable<File>): Promise<ImportedRun> {
  const files = resultFiles(selection);
  const bytes = await files.spec.arrayBuffer();
  const spec = readSpec(bytes);
  const start = timestamp(spec.start_ns);
  const end = timestamp(spec.end_ns);
  if (BigInt(start) >= BigInt(end)) throw new Error("Invalid simulation time window.");
  if (!Array.isArray(spec.instruments) || !spec.instruments.length) throw new Error("Missing instruments in simulation.json.");
  const instruments = new Set(spec.instruments);
  const research = files.research ? parse(await files.research.text(), "research.json") : {};
  const notes: Notes = {};
  for (const key of Object.keys(noteLabels) as (keyof Notes)[]) {
    if (research[key] != null) notes[key] = text(research[key], key, 4000);
  }
  const title = research.title != null ? text(research.title, "title") : files.root || "Imported run";
  const batch = spec.strategy_cases ?? [];
  if (!Array.isArray(batch) || batch.length > 256) throw new Error("Expected at most 256 strategy cases.");
  if (batch.length && spec.output != null) throw new Error("A batch must declare outputs on its cases.");
  const rows = batch.length ? batch.map(row => object(row, "strategy case")) : [spec];
  const names = rows.map((row, i) => row.name == null ? `strategy_${i + 1}` : text(row.name, "case name"));
  if (new Set(names).size !== names.length) throw new Error("Duplicate case name.");
  const study = readStudy(research, batch.length ? names : [], start, end);
  const specHash = await hash(bytes);
  if (research.spec_sha256 != null && research.spec_sha256 !== specHash) throw new Error("The spec differs from the research report.");
  const outputs = await readOutputs(files, rows, names, research.summary_sha256);
  const gasRequired = spec.gas != null && Object.keys(object(spec.gas, "gas")).length > 0;
  const summaries = outputs.map((raw, index) => {
    try {
      const result = summary(raw, instruments);
      if (gasRequired && result.gas_quote == null) throw new Error("Missing gas costs declared by this spec.");
      return result;
    } catch (error) {
      if (!batch.length || !(error instanceof Error)) throw error;
      throw new Error(`Case “${names[index]}” · ${error.message}`);
    }
  });
  // Folder and research labels can change without creating a new experiment.
  const identity = {
    specHash, summaries, recordedAt: study.recordedAt,
    phase: study.phase === "unspecified" ? undefined : study.phase, cutoff: study.cutoff,
  };
  const id = "local-" + (await hash(JSON.stringify(identity))).slice(0, 24);

  // Retain a fingerprint of all declared replay conditions, never raw paths.
  // A case's own starting positions and simulators replace the common ones.
  const shared = { ...spec, strategy_path: undefined, strategy_cases: undefined, output: undefined, starting_positions: undefined, target_base_quantities: undefined };
  const sharedHash = await hash(JSON.stringify([shared, notes.dataset, notes.revision, study.cutoff]));
  const start_ns = Number(start);
  const end_ns = Number(end);
  const cases: SimulationCase[] = await Promise.all(rows.map(async (row, index) => {
    const summary = summaries[index];
    const targets = row.target_base_quantities ?? spec.target_base_quantities;
    const conditions = await hash(JSON.stringify([sharedHash, row.starting_positions ?? spec.starting_positions ?? {}, summary.gas_quote != null,
      ...(row.simulators == null ? [] : [row.simulators]),
      // Keyed, so it cannot be mistaken for the simulators above.
      ...(targets == null ? [] : [{ target_base_quantities: targets }])]));
    return {
      id: `${id}--${index + 1}`, run_id: id, name: batch.length ? names[index] : title,
      summary, start_ns, end_ns, replay: { start, end, conditions, phase: study.phase, baseline: names[index] === study.baseline },
      instruments: Object.keys(summary.instr_stats!).sort(),
    };
  }));
  return { id, title, start_ns, end_ns, specHash, notes, study, cases, savedAt: Date.now() };
}
