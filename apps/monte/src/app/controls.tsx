import { useEffect } from "react";
import { Button, CompareTable, ModalNote, useConfirm, useToast, type ConfirmOptions } from "../ds/index.ts";
import * as f from "../lib/format.ts";
import { telemetry, sameMode } from "../lib/health.ts";
import { dataLive, executionLabel, now, pendingDone, setPending, state, tradedInstruments, useTopics, type Pending } from "../lib/store.ts";
import { quoteOf } from "../lib/market.ts";
import { dispatchControl, validRequest } from "../lib/controlRequests.ts";
import { limitEffect, type StrategyCommand } from "../lib/controlPolicy.ts";
import type { Strategy } from "../lib/types.ts";

export { refusalNote } from "../lib/controlPolicy.ts";
export { controlState, recheckControls } from "../lib/controlRequests.ts";

/** How long a strategy has to show an accepted change before the console says it has not. */
export const CONFIRM_TIMEOUT_MS = 5000;

export const MODE_CHOICES = [
  { mode: "Normal", label: "Normal", text: "Quote both sides" },
  { mode: "ReducePosition", label: "Reduce", text: "Only place orders that reduce the position" },
  { mode: "Stopped", label: "Stop", text: "Cancel orders and stop quoting" },
] as const;

/** The mode a control can set that matches the strategy's current mode. */
export function settableMode(mode: unknown): string {
  return MODE_CHOICES.find(choice => sameMode(mode, choice.mode))?.mode ?? "";
}

function ConfirmAction({ valid, confirm, dialog }: { valid: () => boolean; confirm: () => void; dialog: ConfirmOptions }) {
  useTopics("tick", "status", "strategies");
  const ready = valid();
  return <Button disabled={!ready} variant={dialog.danger ? "danger" : "primary"} onClick={confirm}>
    {ready ? dialog.confirmLabel : "State changed · reopen"}
  </Button>;
}

function StatusAge({ strategy }: { strategy: Strategy }) {
  useTopics("tick", "status");
  const age = telemetry(strategy, now()).ageMs;
  const live = dataLive();
  return <ModalNote tone={live ? "age" : "danger"}>
    Execution · {state.environment === "Mock" ? "Mock" : executionLabel(strategy.execution_mode)}.{" "}
    {live ? "" : "Connection interrupted. Delivery is uncertain. "}
    {age == null ? "Status age unknown." : `Reviewed status from ${f.age(age)}.`}
  </ModalNote>;
}

export function useStrategyControl() {
  const confirm = useConfirm();
  const toast = useToast();

  const epoch = state.connectionEpoch;
  async function send(strategy: Strategy, what: string, payload: StrategyCommand, dialog: ConfirmOptions, held = false) {
    const name = f.strategyName(strategy.strategy_id);
    const valid = () => validRequest(strategy, payload, epoch);
    if (!valid()) {
      toast("Status changed. Review the current strategy before trying again.", "error");
      return false;
    }
    if (!held && !(await confirm({
      ...dialog,
      renderAction: accept => <ConfirmAction valid={valid} confirm={accept} dialog={dialog} />,
    }))) return false;
    const { outcome, message } = await dispatchControl(strategy, payload, epoch, what);
    switch (outcome) {
      case "changed": toast("State changed. Review the current status and try again.", "error"); return false;
      case "superseded": toast(`${name} · ${what} superseded or strategy restarted. Check the log.`, "info"); return false;
      case "unknown":
        toast(`${name} · ${what} may have applied (${message}). Check its status and log before retrying.`, "error");
        return false;
      case "refused": toast(`${name} · ${what} refused. ${message}`, "error"); return false;
      case "waiting": toast(`${what} sent to ${name}. Waiting for status.`, "info", undefined, `control:${strategy.strategy_id}`); return true;
      case "applied": toast(`${name} · ${what} applied`, "ok"); return true;
    }
  }

  return {
    setMode(strategy: Strategy, mode: string, held = false) {
      const name = f.strategyName(strategy.strategy_id);
      const effect = mode === "Stopped"
        ? "Stopping cancels its orders and it stops quoting until another mode is selected."
        : mode === "ReducePosition" ? "This permits new orders that reduce its position, including when leaving Stopped."
          : "Normal allows quoting again when trading conditions permit.";
      // Stop is an action, not a place to switch to: it reads as one.
      const action = mode === "Stopped" ? "Stop" : `Switch to ${f.modeLabel(mode)}`;
      return send(strategy, action, { command: "set_mode", mode }, {
        title: mode === "Stopped" ? `Stop ${name}?` : `Switch ${name} to ${f.modeLabel(mode)}?`,
        body: <><b>{name}</b> is in <b>{f.modeLabel(strategy.mode)}</b>. {effect}<StatusAge strategy={strategy} /></>,
        confirmLabel: action,
        danger: mode === "Stopped",
      }, held);
    },
    setLimits(strategy: Strategy, reduce: number, shutdown: number) {
      const name = f.strategyName(strategy.strategy_id);
      const drawdown = f.finite(strategy.drawdown);
      // A limit at or under the drawdown acts the moment it is applied; 0 is off.
      const trips = drawdown == null ? null : limitEffect(strategy, reduce, shutdown);
      const unit = quoteOf(tradedInstruments(strategy)) || "quote currency";
      return send(strategy, `Limits ${f.exactLimit(reduce)} / ${f.exactLimit(shutdown)} ${unit}`, { command: "set_drawdown_params", drawdown_reduce: reduce, drawdown_shutdown: shutdown }, {
        title: `Change ${name}'s drawdown limits?`,
        body: (
          <>
            <CompareTable rows={[
              { label: `Reduce at (${unit})`, before: f.exactLimit(strategy.drawdown_reduce), after: f.exactLimit(reduce) },
              { label: `Stop at (${unit})`, before: f.exactLimit(strategy.drawdown_shutdown), after: f.exactLimit(shutdown) },
            ]} />
            <ModalNote>{drawdown == null ? "Current drawdown is unknown: the PnL mark is invalid." : `Current drawdown is ${f.fixed(drawdown, 2)}.`}</ModalNote>
            {trips ? (
              <ModalNote tone="danger">
                The new {trips === "Stopped" ? "stop" : "reduce"} limit is at or below the current drawdown: {name} switches
                to <b>{trips}</b> as soon as it is applied.
              </ModalNote>
            ) : null}
            <StatusAge strategy={strategy} />
          </>
        ),
        confirmLabel: trips ? `Apply and switch to ${trips}` : "Apply limits",
        danger: trips != null,
      });
    },
    resetHighWaterMark(strategy: Strategy, held = false) {
      return send(strategy, "Reset high water mark", { command: "reset_high_water_mark" }, {
        title: `Reset ${f.strategyName(strategy.strategy_id)}'s high water mark?`,
        body: (
          <>
            The high water mark of <b>{f.strategyName(strategy.strategy_id)}</b> moves
            from {f.fixed(strategy.high_water_mark, 2)} to its current PnL, {f.signed(strategy.pnl, 2)}.
            Drawdown restarts from zero, which loosens the limits in effect.
            <StatusAge strategy={strategy} />
          </>
        ),
        confirmLabel: "Reset",
        danger: true,
      }, held);
    },
  };
}

/** What a pending change says, for tags and notes. */
export function pendingLabel(pending: Pending): string {
  if (pending.unknown) return "No reply · checking status…";
  return pending.kind === "mode"
    ? `Switching to ${f.modeLabel(pending.mode)}…`
    : `Applying limits ${f.exactLimit(pending.reduce)} / ${f.exactLimit(pending.shutdown)}…`;
}

/**
 * Settles pending changes: confirms one when the strategy's status shows it,
 * and says so plainly when it has not after a few seconds.
 */
export function PendingWatcher() {
  useTopics("strategies", "tick");
  const toast = useToast();
  useEffect(() => {
    for (const [id, pending] of state.pending) {
      const strategy = state.strategies.get(id);
      const name = f.strategyName(id);
      if (dataLive() && strategy && pendingDone(strategy, pending)) {
        setPending(id, null);
        pending.settle?.("applied");
        toast(pending.kind === "mode" ? `${name} is now ${f.modeLabel(strategy.mode)}` : `${name} limits applied`, "ok", undefined, `control:${id}`);
      } else if (Date.now() - pending.since > CONFIRM_TIMEOUT_MS) {
        setPending(id, null);
        const still = "no matching status received. The result is unknown";
        pending.settle?.("unconfirmed", still);
        toast(`${name} has not confirmed the change: ${still}. Check its log.`, "error", undefined, `control:${id}`);
      }
    }
  });
  return null;
}
