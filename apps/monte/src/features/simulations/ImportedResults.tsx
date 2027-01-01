import { useRef, useState } from "react";
import { Button, Card, CardBody, CardHeader, DataTable, useConfirm, useToast, type Column } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { reasonLabel, rejectReasons, setCompare, simView } from "../../lib/simulations.ts";
import type { SimulationCase, SimulationInstrumentStats } from "../../lib/types.ts";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { importResults, noteLabels, type ImportedRun } from "./importResults.ts";
import { replayUtc } from "./research.ts";
import { removeRun, saveRun } from "./library.ts";

export function ImportButton({ onImported, onError }: { onImported: () => void; onError: (message: string) => void }) {
  const picker = useRef<HTMLInputElement>(null);
  const [busy, setBusy] = useState(false);
  const toast = useToast();
  async function read(files: File[]) {
    if (!files.length) return;
    setBusy(true);
    onError("");
    try {
      const run = await importResults(files);
      await saveRun(run);
      onImported();
      toast(`Imported ${run.cases.length} ${f.plural(run.cases.length, "case")}`, "ok");
    } catch (error) {
      onError(error instanceof Error && !(error instanceof DOMException) ? error.message : "Could not read or save this run. Check file access and local storage.");
    } finally {
      setBusy(false);
    }
  }
  return (
    <>
      <input hidden ref={picker} type="file" multiple onChange={event => {
        const files = Array.from(event.currentTarget.files ?? []);
        event.currentTarget.value = "";
        void read(files);
      }} />
      <Button busy={busy} icon="plus" data-tip="Choose a simulation output folder. Results stay on this device." onClick={() => {
        const input = picker.current!;
        input.setAttribute("webkitdirectory", "");
        input.click();
      }}>Import results</Button>
    </>
  );
}

export function RemoveRun({ run }: { run: ImportedRun }) {
  const confirm = useConfirm();
  const toast = useToast();
  const remove = async () => {
    if (!await confirm({
      title: "Remove imported run?", body: `Remove “${run.title}” from this library. The original files stay on disk.`,
      confirmLabel: "Remove", danger: true,
    })) return;
    try {
      await removeRun(run.id);
      setCompare(simView().compare.filter(id => !run.cases.some(sim => sim.id === id)));
    } catch {
      toast("Could not remove this run from local storage.", "error");
    }
  };
  return <Button variant="ghost" size="sm" aria-label={`Remove ${run.title}`} onClick={remove}>Remove</Button>;
}

const quantity = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 9 });
export function baseQuantity(value: number | null | undefined) {
  return value == null ? "—" : quantity.format(value);
}

type InstrumentRow = SimulationInstrumentStats & { instrument: string };
const columns: Column<InstrumentRow>[] = [
  { key: "market", header: "Instrument", render: row => <MarketName instrument={row.instrument} size="sm" /> },
  { key: "fills", header: "Fills", align: "right", render: row => row.num_fills?.toLocaleString("en-US") },
  { key: "volume", header: "Volume (base)", align: "right", render: row => baseQuantity(row.volume) },
  { key: "passive", header: "Passive", align: "right", render: row => f.percent(row.volume ? row.pass_volume! / row.volume : null, 1) },
  { key: "low", header: "Min position", align: "right", render: row => baseQuantity(row.min_position) },
  { key: "high", header: "Max position", align: "right", render: row => baseQuantity(row.max_position) },
  { key: "position", header: "End position", align: "right", render: row => baseQuantity(row.ending_position) },
  { key: "mark", header: "End mark", align: "right", render: row => f.price(row.ending_mark_price) },
];

type ReasonRow = ReturnType<typeof rejectReasons>[number];
const reasonColumns: Column<ReasonRow>[] = [
  { key: "reason", header: "Reason", render: row => reasonLabel(row.reason) },
  { key: "submits", header: "Submits", align: "right", render: row => row.submits.toLocaleString("en-US") },
  { key: "cancels", header: "Cancels", align: "right", render: row => row.cancels.toLocaleString("en-US") },
];

export function ImportedResults({ run, sim }: { run: ImportedRun; sim: SimulationCase }) {
  const rows = sim.instruments.map(instrument => ({ instrument, ...sim.summary.instr_stats![instrument] }));
  const reasons = rejectReasons(sim);
  const keys = Object.keys(noteLabels) as (keyof typeof noteLabels)[];
  return (
    <>
      <Card flush>
        <CardHeader title="Execution summary" subtitle="The summary has no PnL history or maximum drawdown." />
        <DataTable label="Execution by instrument" columns={columns} rows={rows} rowKey={row => row.instrument} />
      </Card>
      {reasons.length > 0 && <Card flush>
        <CardHeader title="Why the venue refused" subtitle="Rejected submits and cancels, over all instruments" />
        <DataTable label="Rejects by reason" columns={reasonColumns} rows={reasons} rowKey={row => row.reason} dense />
      </Card>}
      {Object.keys(run.notes).length > 0 && (
        <Card>
          <CardHeader title="Research notes" subtitle="Provided with this run · Unverified" />
          <CardBody><dl className="sim__notes">
            {keys.map(key => run.notes[key] && <div key={key}><dt>{noteLabels[key]}</dt><dd>{run.notes[key]}</dd></div>)}
          </dl></CardBody>
        </Card>
      )}
      <Card>
        <CardHeader title="Run details" subtitle="Imported on this device" />
        <CardBody><dl className="sim__notes">
          <div><dt>Window (UTC)</dt><dd>{sim.replay ? `${replayUtc(sim.replay.start)} → ${replayUtc(sim.replay.end)}` : "Reimport to verify this window."}</dd></div>
          {!run.study?.cutoff && (run.study?.phase === "out_of_sample" || run.study?.phase === "validation") &&
            <div><dt>Training end (UTC)</dt><dd>Not provided. Training overlap cannot be checked.</dd></div>}
          {run.study?.cutoff && <div><dt>Training end (UTC)</dt><dd>{replayUtc(run.study.cutoff)}</dd></div>}
          {run.study?.baseline && <div><dt>Suggested baseline</dt><dd>{run.study.baseline}</dd></div>}
          {run.study?.recordedAt != null && <div><dt>Recorded (UTC)</dt><dd>{new Date(run.study.recordedAt).toISOString()}</dd></div>}
          <div><dt>Spec SHA-256</dt><dd><code>{run.specHash}</code></dd></div>
        </dl></CardBody>
      </Card>
    </>
  );
}
