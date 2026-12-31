import { fetchLog } from "./api.ts";
import { invalidate, replaceLog, state } from "./store.ts";

// Only a dropped stream invalidates reads. Switching books also reopens the
// stream, but the cached log and any outstanding read remain valid.
let streamEpoch = 0;
export function invalidateLogReads() {
  streamEpoch++;
  state.logStatus.clear();
  invalidate("log");
}

export async function loadLog(id: string) {
  const status = state.logStatus.get(id);
  if (status === "loading" || status === "ready") return;
  const epoch = streamEpoch;
  const session = state.sessions.get(id);
  state.logStatus.set(id, "loading");
  invalidate("log");
  try {
    const { lines } = await fetchLog(id);
    if (epoch !== streamEpoch || state.sessions.get(id) !== session) return;
    if (!Array.isArray(lines)) throw new Error("Missing log");
    replaceLog(id, lines);
    state.logStatus.set(id, "ready");
  } catch {
    if (epoch === streamEpoch && state.sessions.get(id) === session) state.logStatus.set(id, "error");
  } finally {
    if (epoch === streamEpoch && !session && state.sessions.has(id) && state.logStatus.get(id) === "loading") {
      state.logStatus.delete(id);
      void loadLog(id);
    }
    invalidate("log");
  }
}
