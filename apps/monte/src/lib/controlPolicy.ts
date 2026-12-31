import { sameMode, telemetry } from "./health.ts";
import { exactLimit, finite, fixed, modeLabel } from "./format.ts";
import type { ControlPayload, ControlRefusal, Strategy } from "./types.ts";

export type Access = "checking" | "available" | "unknown" | ControlRefusal;
export type StrategyCommand = Extract<ControlPayload, { command: "set_mode" | "reset_high_water_mark" | "set_drawdown_params" }>;

export function controlPolicy(strategy: Strategy, context: {
  enabled: boolean; access: Access; live: boolean; busy: boolean; stopping: boolean; now: number;
}) {
  const { enabled, access, live, busy, stopping, now } = context;
  const refused = access === "token" || access === "read-only";
  const known = ["Normal", "ReducePosition", "Stopped"].some(mode => sameMode(strategy.mode, mode));
  const fresh = live && known && telemetry(strategy, now).state === "online";
  const stale = !fresh || access !== "available";
  const reason = !enabled ? "Read-only console"
    : refused ? refusalNote(access)
    : busy ? "A change is on its way"
    : !known ? "Mode unknown. Only Stop can be requested"
    : !fresh ? "Data is not current. Only Stop can be requested"
    : stale ? "Control access unverified. Only Stop can be requested" : "";
  const allows = (mode?: string) => enabled && !refused && (mode === "Stopped" ? !stopping : !busy && !stale);
  return { busy, stale, reason, allows };
}

export function refusalNote(refusal: ControlRefusal) {
  return refusal === "token" ? "The backend requires a control token" : "The backend is read-only";
}

export function limitEffect(strategy: Strategy, reduce: number, shutdown: number) {
  const d = finite(strategy.drawdown);
  return d == null ? "unknown" : shutdown > 0 && shutdown <= d ? "Stopped" : reduce > 0 && reduce <= d ? "Reduce" : null;
}

/** What a control changes, as it stood when it was sent. `after` is left out when only the strategy knows it. */
export interface Change { label: string; before: string; after?: string }

export function changesOf(strategy: Strategy, command: ControlPayload): Change[] {
  switch (command.command) {
    case "set_mode": return [{ label: "Mode", before: modeLabel(strategy.mode), after: modeLabel(command.mode) }];
    case "set_drawdown_params": return [
      { label: "Reduce at", before: exactLimit(strategy.drawdown_reduce), after: exactLimit(command.drawdown_reduce) },
      { label: "Stop at", before: exactLimit(strategy.drawdown_shutdown), after: exactLimit(command.drawdown_shutdown) },
    ].filter(change => change.before !== change.after);
    // It moves to whatever the PnL is when the strategy gets it.
    case "reset_high_water_mark": return [{ label: "High water mark reset", before: fixed(strategy.high_water_mark, 2) }];
    default: return [];
  }
}

/** Check the facts that made the operator's decision meaningful. */
export function canConfirm(before: Strategy, current: Strategy | undefined, command: StrategyCommand,
  sameConnection: boolean, allows: (mode?: string) => boolean): boolean {
  if (!current || before.strategy_id !== current.strategy_id || before.session_id !== current.session_id) return false;
  if (!allows(command.command === "set_mode" ? command.mode : undefined)) return false;
  if (command.command === "set_mode" && command.mode === "Stopped") return true;
  if (!sameConnection || before.execution_mode !== current.execution_mode || before.mode !== current.mode) return false;
  if (command.command === "set_mode") return true;
  if (before.drawdown_reduce !== current.drawdown_reduce || before.drawdown_shutdown !== current.drawdown_shutdown) return false;
  if (command.command === "reset_high_water_mark") return current.pnl_mark_valid !== false && finite(current.pnl) != null
    && before.high_water_mark === current.high_water_mark;
  const { drawdown_reduce: reduce, drawdown_shutdown: shutdown } = command;
  return limitEffect(before, reduce, shutdown) === limitEffect(current, reduce, shutdown);
}
