import { HoldButton, Segmented } from "../../ds/index.ts";
import { controlsEnabled } from "../../lib/api.ts";
import { isStopped } from "../../lib/health.ts";
import { state } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { MODE_CHOICES, controlState, settableMode, useStrategyControl } from "../../app/controls.tsx";

/** Whether this console can send anything: controls built in, and not refused by the backend. */
export const canControl = () => controlsEnabled && !state.controlsRefused;

/**
 * The strategy's mode, to change from its header. A choice asks to confirm;
 * holding Stop does not, so the way out is one gesture away wherever the page
 * is scrolled to.
 */
export function ModeControl({ strategy }: { strategy: Strategy }) {
  const control = useStrategyControl();
  const current = settableMode(strategy.mode);
  const gate = controlState(strategy);
  if (!canControl()) return null;
  const stopped = isStopped(strategy.mode) && !gate.busy;
  return (
    <div className="mode-control">
      <Segmented
        label="Mode"
        value={current}
        options={MODE_CHOICES.filter(choice => choice.mode !== "Stopped" || stopped).map(choice => {
          const blocked = choice.mode !== current && !gate.allows(choice.mode);
          return { value: choice.mode as string, label: choice.mode === "Stopped" ? "Stopped" : choice.label, title: blocked ? gate.reason : choice.text, disabled: blocked };
        })}
        onChange={mode => {
          const choice = MODE_CHOICES.find(item => item.mode === mode);
          if (choice && choice.mode !== current && gate.allows(choice.mode)) void control.setMode(strategy, choice.mode);
        }}
      />
      {stopped ? null : (
        <HoldButton
          icon="stop"
          disabled={!gate.allows("Stopped")}
          holdingLabel="Keep holding"
          doneLabel="Stopping"
          onConfirm={() => control.setMode(strategy, "Stopped", true)}
          onKeyboard={() => control.setMode(strategy, "Stopped")}
        >
          Hold to stop
        </HoldButton>
      )}
    </div>
  );
}
