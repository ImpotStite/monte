import { useState } from "react";
import { Button, Modal, NativeSelect, Notice, Tag } from "../../ds/index.ts";
import type { Plan } from "./jobs.ts";
import { PHASES, replayUtc } from "./research.ts";

export function Launch({ plans, warning, onStart, onClose }: {
  plans: Plan[]; warning: string; onStart: (plan: Plan) => void; onClose: () => void;
}) {
  const [id, setId] = useState(plans[0].id);
  const plan = plans.find(item => item.id === id)!;
  return (
    <Modal label="Run simulation" onClose={onClose} className="sim-launch">
      <div className="ds-modal__body">
        <h2 className="ds-modal__title">Run simulation</h2>
        <p className="ds-modal__text">Runs locally, without placing live orders. Keep the local mock running until you save the results.</p>
        {warning && <Notice tone="warning">{warning}</Notice>}
        {plans.length > 1 && <NativeSelect label="Simulation plan" value={id} onChange={setId}
          options={plans.map(item => ({ value: item.id, label: item.available ? item.title : `${item.title} · Preview only` }))} />}
        <PlanSummary plan={plan} showTitle={plans.length === 1} />
      </div>
      <div className="ds-modal__footer">
        <Button variant="ghost" onClick={onClose}>Cancel</Button>
        <Button variant="primary" icon="play" disabled={!plan.available} onClick={() => onStart(plan)}>{plan.demo ? "Start demo" : "Start simulation"}</Button>
      </div>
    </Modal>
  );
}

export function PlanSummary({ plan, showTitle, agent }: { plan: Plan; showTitle: boolean; agent?: boolean }) {
  return (
    <div className="sim-launch__plan" aria-live="polite">
      <div className="sim-jobs__line">
        <Tag outline>{plan.demo ? "Synthetic demo" : "Recorded data"}</Tag>
        {plan.phase !== "unspecified" && <Tag outline>{PHASES[plan.phase]}</Tag>}
      </div>
      {showTitle && <strong>{plan.title}</strong>}
      <p>{plan.hypothesis}</p>
      <dl className="sim__notes">
        {plan.dataset && <div><dt>Dataset</dt><dd>{plan.dataset}</dd></div>}
        <div><dt>Window (UTC)</dt><dd>{replayUtc(plan.start)} → {replayUtc(plan.end)}</dd></div>
        {plan.cutoff && <div><dt>Training end (UTC)</dt><dd>{replayUtc(plan.cutoff)}</dd></div>}
        {plan.parameters && <div><dt>Parameters</dt><dd>{plan.parameters}</dd></div>}
        {plan.revision && <div><dt>Revision</dt><dd>{plan.revision}</dd></div>}
        <div><dt>Instruments</dt><dd>{plan.instruments.join(", ")}</dd></div>
        <div><dt>Cases ({plan.cases.length})</dt><dd>{plan.cases.join(", ")}</dd></div>
        {plan.baseline && <div><dt>Baseline</dt><dd>{plan.baseline}</dd></div>}
        {plan.limitations && <div><dt>Limitations</dt><dd>{plan.limitations}</dd></div>}
      </dl>
      {!plan.available && <Notice tone="warning">Preview only. {agent
        ? "Ask for a new plan when the local simulator is available."
        : "Reopen this dialog when the local simulator is available."} You can still run the synthetic demo.</Notice>}
    </div>
  );
}
