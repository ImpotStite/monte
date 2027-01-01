// Backend transport shared by the console and the connection step.

import { isDesktop, generation } from "./desktop.ts";
import type { ControlPayload, ControlRefusal, History, LogLine, SimulationDetail, SimulationList, Snapshot, Strategy } from "./types.ts";

declare const __MONTE__: { controlsEnabled: boolean; clickTrading?: boolean; backendLabel: string; backendUrl: string };

const config = typeof __MONTE__ === "undefined"
  ? { controlsEnabled: false, backendLabel: "", backendUrl: "" }
  : __MONTE__;
const base = isDesktop ? "" : String(config.backendUrl || "").replace(/\/+$/, "");

export const controlsEnabled = config.controlsEnabled === true;
/**
 * Click trading is built in only on request (MONTE_CLICK_TRADING=1): the
 * runtime must take order commands, and today's refuses them. Without it the
 * console offers no way to arm it; manual orders already on a book still
 * show and cancel.
 */
export const clickTradingBuilt = controlsEnabled && config.clickTrading === true;
export const backendLabel = isDesktop ? "Desktop connection" : config.backendLabel || "Local backend";

const url = (path: string) => isDesktop
  ? path + (path.includes("?") ? "&" : "?") + "monte_generation=" + generation
  : base + path;

export interface StreamHandlers {
  snapshot: (data: Snapshot) => void;
  log: (data: { strategy_id: string; lines?: LogLine[] }) => void;
  instruments: (data: { available_instruments?: string[] }) => void;
  /**
   * The stream (re)opened. `resumed` when it follows one that dropped, so
   * what was broadcast meanwhile (log lines) was missed; not when it was only
   * reopened for other books.
   */
  open?: (info: { resumed: boolean }) => void;
  /** The stream is quiet but the backend answered its health check. */
  alive?: () => void;
  /**
   * The stream dropped. `retryAt` is when it will be opened again, or null
   * while the browser retries by itself; `silent` when it was dropped here
   * because nothing arrived and the backend did not answer either.
   */
  error?: (info: { retryAt: number | null; silent?: boolean }) => void;
}

/** Waits between attempts to reopen a stream the browser gave up on. */
export const RETRY_DELAYS_MS = [1000, 2000, 5000, 10_000, 30_000];

/**
 * The backend sends updates only when something changes, and its keepalive
 * is an SSE comment the browser never reports. So a quiet stream is not a
 * dead one: after this long without events the backend is asked whether it
 * is there, and the stream is reopened only if it does not answer.
 */
const SILENCE_LIMIT_MS = 5000;
/**
 * A new set of books waits this long before the stream is reopened for it,
 * so moving through strategies with j / k reopens it once, not per key: each
 * reopen starts the backend's compression afresh and resends every book.
 */
const REOPEN_DELAY_MS = 300;
const PROBE_TIMEOUT_MS = 5000;
/** A stream quiet this long is reopened even if the backend answers, in case only the stream stalled. */
const REOPEN_QUIET_MS = 60_000;

/** Whether the backend answers its health check in time. */
export async function backendAnswers(): Promise<boolean> {
  const abort = new AbortController();
  const timer = window.setTimeout(() => abort.abort(), PROBE_TIMEOUT_MS);
  try {
    const response = await fetch(url("/healthz"), { signal: abort.signal, cache: "no-store" });
    // The backend answers a bare "ok"; anything else (a proxy's fallback page) is not it.
    return response.ok && (await response.text()).trim() === "ok";
  } catch {
    return false;
  } finally {
    window.clearTimeout(timer);
  }
}

/** Compare the viewer's current inventory with an empty stream. Never merge
 * this response into the live store or use it to authorize controls. */
export async function checkStrategyCount(): Promise<number | null> {
  try {
    const response = await fetch(url("/state.json"), {
      cache: "no-store", redirect: "error", signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
    });
    if (!response.ok) return null;
    const snapshot: Snapshot = await response.json();
    if (!snapshot.status?.connection || !Array.isArray(snapshot.strategies)
        || !snapshot.strategies.every(s => typeof s?.strategy_id === "string" && s.strategy_id.length)) return null;
    return snapshot.strategies.length;
  } catch {
    return null;
  }
}

/** The wait before attempt `attempt` (counted from 0). */
export function retryDelay(attempt: number): number {
  return RETRY_DELAYS_MS[Math.min(attempt, RETRY_DELAYS_MS.length - 1)];
}

/**
 * Opens the event stream for the given ladder instruments. Calling `open`
 * again with a different set replaces the stream, as the backend sends books
 * only for the instruments a stream asks for.
 *
 * The browser retries a dropped stream by itself, but gives up for good when
 * the server answers with an error (a proxy whose backend is down does), so
 * a closed stream is reopened here, with growing waits, until it comes back.
 */
export function createStream(handlers: StreamHandlers) {
  let source: EventSource | null = null;
  let key: string | null = null;
  let attempt = 0;
  let retryTimer: number | undefined;
  let lastEvent = 0;
  let watchdog: number | undefined;
  let probing = false;
  let lastAlive = 0;
  /** The instruments the open stream was opened with. */
  let sourceKey: string | null = null;
  let reopenTimer: number | undefined;
  /** A stream dropped since the last one opened: events may have been missed. */
  let dropped = false;

  function connect() {
    window.clearTimeout(retryTimer);
    window.clearTimeout(reopenTimer);
    retryTimer = undefined;
    reopenTimer = undefined;
    source?.close();
    sourceKey = key;
    lastEvent = Date.now();
    lastAlive = lastEvent;
    const current = new EventSource(url(`/events?instruments=${encodeURIComponent(key ?? "")}`));
    source = current;
    const json = <T,>(handler: (data: T) => void) => (event: MessageEvent) => {
      if (source !== current) return;
      lastEvent = Date.now();
      attempt = 0;
      try {
        handler(JSON.parse(event.data) as T);
      } catch (error) {
        console.error("bad event", error);
      }
    };
    for (const name of ["snapshot", "books", "status", "strategies"]) {
      current.addEventListener(name, json(handlers.snapshot) as EventListener);
    }
    current.addEventListener("strategy_log", json(handlers.log) as EventListener);
    current.addEventListener("instruments", json(handlers.instruments) as EventListener);
    current.addEventListener("open", () => {
      if (source !== current) return;
      lastEvent = Date.now();
      const resumed = dropped;
      dropped = false;
      handlers.open?.({ resumed });
    });
    current.onerror = () => {
      if (source !== current) return;
      dropped = true;
      if (current.readyState === EventSource.CLOSED) scheduleRetry();
      else handlers.error?.({ retryAt: null });
    };
    if (watchdog == null) {
      watchdog = window.setInterval(() => {
        const quietSince = Math.max(lastEvent, lastAlive);
        if (!source || retryTimer != null || probing || Date.now() - quietSince <= SILENCE_LIMIT_MS) return;
        const quiet = source;
        probing = true;
        void backendAnswers().then(alive => {
          probing = false;
          if (source !== quiet) return; // replaced or closed meanwhile
          if (alive) {
            // Quiet but there: nothing changed. Keep the stream, unless it
            // has been quiet so long that the stream itself may have stalled.
            lastAlive = Date.now();
            if (lastAlive - lastEvent > REOPEN_QUIET_MS) {
              dropped = true;
              connect();
            }
            else handlers.alive?.();
            return;
          }
          quiet.close();
          scheduleRetry(true);
        });
      }, 2000);
    }
  }

  function scheduleRetry(silent = false) {
    dropped = true;
    const wait = retryDelay(attempt);
    attempt += 1;
    window.clearTimeout(retryTimer);
    retryTimer = window.setTimeout(connect, wait);
    handlers.error?.({ retryAt: Date.now() + wait, silent });
  }

  function open(instruments: Iterable<string>) {
    const next = Array.from(new Set(instruments)).sort().join(",");
    if (next === key && (source || reopenTimer != null)) return;
    key = next;
    // A closed or retrying stream is left to its retry; it opens with the new set.
    if (retryTimer != null) return;
    // Back to what the open stream already carries: nothing to reopen.
    if (source && next === sourceKey) {
      window.clearTimeout(reopenTimer);
      reopenTimer = undefined;
      return;
    }
    if (!source) {
      connect();
      return;
    }
    window.clearTimeout(reopenTimer);
    reopenTimer = window.setTimeout(connect, REOPEN_DELAY_MS);
  }

  return {
    open,
    /** Reconnects now instead of waiting for the next attempt. */
    retryNow() {
      if (key == null) return;
      attempt = 0;
      connect();
    },
    close: () => {
      window.clearTimeout(retryTimer);
      window.clearTimeout(reopenTimer);
      reopenTimer = undefined;
      sourceKey = null;
      window.clearInterval(watchdog);
      retryTimer = undefined;
      watchdog = undefined;
      source?.close();
      source = null;
      key = null;
    },
  };
}

/** How long a history or log request may take before it is given up. */
const FETCH_TIMEOUT_MS = 15_000;

async function getJson<T>(path: string): Promise<T> {
  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(), FETCH_TIMEOUT_MS);
  try {
    const response = await fetch(url(path), { signal: abort.signal });
    if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
    return (await response.json()) as T;
  } finally {
    clearTimeout(timer);
  }
}

type ControlBody = { accepted?: boolean; message?: string; status?: Strategy };

/** A control's reply: JSON when it is an object, its text as the message otherwise. */
export function parseControlBody(text: string): ControlBody {
  if (!text.trim()) return {};
  try {
    const parsed: unknown = JSON.parse(text);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? (parsed as ControlBody) : { message: text.trim() };
  } catch {
    return { message: text.trim() };
  }
}

export function fetchHistory(strategyId: string): Promise<History> {
  return getJson(`/strategy-history?strategy_id=${encodeURIComponent(strategyId)}`);
}

export function fetchLog(strategyId: string): Promise<{ lines?: LogLine[] }> {
  return getJson(`/strategy-log?strategy_id=${encodeURIComponent(strategyId)}`);
}

/**
 * Simulation results the backend can read. Null when it serves none: a
 * backend that predates them answers 404, and a static host answers with a
 * page rather than JSON.
 */
export async function fetchSimulations(): Promise<SimulationList | null> {
  try {
    const list = await getJson<SimulationList>("/simulations");
    return Array.isArray(list?.runs) ? list : null;
  } catch (error) {
    if (error instanceof SyntaxError || (error instanceof Error && error.message.endsWith("HTTP 404"))) return null;
    throw error;
  }
}

export function fetchSimulation(id: string): Promise<SimulationDetail> {
  return getJson(`/simulations/${encodeURIComponent(id)}`);
}

export interface ControlResult {
  accepted: boolean;
  message: string;
  status: Strategy | null;
  /**
   * The request reached the backend but no answer came back from the
   * strategy, so the change may or may not have been applied.
   */
  unknown: boolean;
  /** The backend refuses every control, and why; null when it took this one in. */
  refused?: ControlRefusal | null;
}

/**
 * The refusal of every control a backend's answer states, or null. Both come
 * as a 403; only the message tells a missing or wrong control token from a
 * read-only backend.
 */
export function controlRefusal(status: number, message: string): ControlRefusal | null {
  if (status !== 403) return null;
  if (/control.token/i.test(message)) return "token";
  if (/read.only/i.test(message)) return "read-only";
  // Another 403 (a proxy, say) refuses this request, not every control.
  return null;
}

/** How long to wait for a control's answer before calling it unknown. */
export const CONTROL_TIMEOUT_MS = 10_000;

/** Sends one control command. */
export async function sendControl(strategyId: string, payload: ControlPayload): Promise<ControlResult> {
  if (!controlsEnabled) {
    return { accepted: false, message: "Controls are disabled in this console", status: null, unknown: false };
  }
  const abort = new AbortController();
  const timer = window.setTimeout(() => abort.abort(), CONTROL_TIMEOUT_MS);
  let response: Response;
  let text: string;
  try {
    response = await fetch(url("/strategy-control"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ strategy_id: strategyId, ...payload }),
      signal: abort.signal,
    });
    text = await response.text();
  } catch (error) {
    const message = (error as Error).name === "AbortError" ? "request timed out" : "connection interrupted";
    return { accepted: false, message, status: null, unknown: true };
  } finally {
    window.clearTimeout(timer);
  }
  return controlReply(strategyId, response.status, text);
}

export function controlReply(id: string, code: number, text: string): ControlResult {
  const body = parseControlBody(text);
  const message = typeof body.message === "string" && body.message ? body.message : `HTTP ${code}`;
  const refused = controlRefusal(code, message);
  const ok = code >= 200 && code < 300;
  // A gateway can fail after forwarding the command. Even a JSON 502
  // with accepted=false can mean that the strategy never replied.
  const rejected = (ok && body.accepted === false) || [400, 401, 403, 404, 409, 422].includes(code)
    || (code === 502 && message === "the tunnel to the backend is not open");
  const validStatus = body.status == null || (body.status.strategy_id === id && typeof body.status.mode === "string");
  const accepted = ok && body.accepted === true && validStatus;
  return { accepted, message, status: accepted ? body.status ?? null : null, unknown: !accepted && !rejected, refused };
}

/**
 * Whether the backend refuses every control, and why, asked once up front so
 * the controls are not shown armed against a backend that refuses them. The
 * request names no strategy: a read-only backend, or one that wants a control
 * token it was not given, refuses it with 403 before reading it; any other
 * rejects it as incomplete without sending anything.
 */
export async function backendRefusesControls(): Promise<ControlRefusal | null | undefined> {
  if (!controlsEnabled) return null;
  const abort = new AbortController();
  const timer = window.setTimeout(() => abort.abort(), PROBE_TIMEOUT_MS);
  try {
    const response = await fetch(url("/strategy-control"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}", signal: abort.signal,
    });
    const body = parseControlBody(await response.text());
    const refusal = controlRefusal(response.status, typeof body.message === "string" ? body.message : "");
    if (refusal) return refusal;
    return response.status === 502 && body.accepted === false &&
      body.message === "strategy control request is missing strategy_id" ? null : undefined;
  } catch {
    return undefined;
  } finally {
    window.clearTimeout(timer);
  }
}

/** Job requests only travel through the console's own local proxy. */
export function simulationJobRequest(path: string, method: "GET" | "POST", signal: AbortSignal, body?: string) {
  if (base || !/^([/][a-z0-9-]+)*$/.test(path)) throw new Error("Local simulation runner unavailable.");
  if (body !== undefined && (path !== "/agent" || method !== "POST")) throw new Error("Invalid simulation request.");
  return fetch(url("/simulations/jobs" + path), {
    method, signal, body, cache: "no-store", mode: "same-origin", redirect: "error",
    credentials: "omit", headers: { "X-Monte-Simulation": "1", ...(body ? { "Content-Type": "application/json" } : {}) },
  });
}
