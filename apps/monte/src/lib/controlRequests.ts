import { backendRefusesControls, controlsEnabled, sendControl } from "./api.ts";
import { canConfirm, controlPolicy, type StrategyCommand } from "./controlPolicy.ts";
import { dataLive, now, setControlAccess, setPending, startAction, state, type Pending } from "./store.ts";
import type { Strategy } from "./types.ts";

let probe = 0;
export async function recheckControls() {
  if (!controlsEnabled) return;
  const epoch = state.connectionEpoch;
  const request = ++probe;
  if (!state.controlsRefused) setControlAccess("checking");
  const refused = await backendRefusesControls();
  if (request !== probe || epoch !== state.connectionEpoch) return;
  if (refused === undefined) setControlAccess(state.controlsRefused ?? "unknown");
  else setControlAccess(refused ?? "available");
}

export function controlState(strategy: Strategy) {
  const id = strategy.strategy_id;
  const sent = state.inflight.get(id);
  const pending = state.pending.get(id);
  return controlPolicy(strategy, {
    enabled: controlsEnabled, live: dataLive(), now: now(), access: state.access,
    busy: !!sent || !!pending,
    stopping: (sent?.command === "set_mode" && sent.mode === "Stopped") ||
      (pending?.kind === "mode" && pending.mode === "Stopped"),
  });
}

export function validRequest(before: Strategy, payload: StrategyCommand, epoch: number) {
  const current = state.strategies.get(before.strategy_id);
  return !!current && canConfirm(before, current, payload, epoch === state.connectionEpoch, controlState(current).allows);
}

type Outcome = "changed" | "superseded" | "unknown" | "refused" | "waiting" | "applied";

/** No async gap between the last check and reserving the strategy's slot. */
export async function dispatchControl(before: Strategy, payload: StrategyCommand, epoch: number, what: string):
Promise<{ outcome: Outcome; message?: string }> {
  if (!validRequest(before, payload, epoch)) return { outcome: "changed" };
  const id = before.strategy_id;
  const current = state.strategies.get(id)!;
  const after = Number(current.received_unix_ms) || 0;
  const settle = startAction(id, what, payload);
  const result = await sendControl(id, payload);
  if (state.inflight.get(id) !== payload || state.strategies.get(id)?.session_id !== before.session_id) {
    settle("unconfirmed", "superseded or strategy restarted");
    return { outcome: "superseded" };
  }
  if (result.refused) {
    probe++;
    setControlAccess(result.refused);
  }
  if (!result.accepted && !result.unknown) {
    settle("refused", result.message);
    return { outcome: "refused", message: result.message };
  }
  // HTTP replies and the stream can arrive in either order. Only a later
  // strategy status on the stream confirms a mode or limit change.
  const tracking = { since: Date.now(), after, session: before.session_id, settle, unknown: result.unknown };
  let pending: Pending | null = null;
  if (payload.command === "set_mode") {
    pending = { ...tracking, kind: "mode", mode: payload.mode };
  } else if (payload.command === "set_drawdown_params") {
    pending = { ...tracking, kind: "limits", reduce: payload.drawdown_reduce, shutdown: payload.drawdown_shutdown };
  }
  if (pending) {
    settle("waiting", result.unknown ? "no reply" : undefined);
    setPending(id, pending);
  } else {
    // A reset has no unique observable target. Never infer it from a zero drawdown.
    settle(result.unknown ? "unconfirmed" : "applied", result.unknown ? result.message : undefined);
  }
  return { outcome: result.unknown ? "unknown" : pending ? "waiting" : "applied", message: result.message };
}
