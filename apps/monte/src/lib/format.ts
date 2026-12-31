// Number, time and label formatting. Pure functions only.

const MINUS = "−";

export function finite(value: unknown): number | null {
  const number = Number(value);
  return value != null && value !== "" && Number.isFinite(number) ? number : null;
}

/**
 * One formatter per number of decimals: `toLocaleString` with options builds
 * a new one on every call, and a markets page formats thousands of prices and
 * sizes a second.
 */
const formatters = new Map<number, Intl.NumberFormat>();
function formatter(decimals: number): Intl.NumberFormat {
  let found = formatters.get(decimals);
  if (!found) {
    found = new Intl.NumberFormat("en-US", { minimumFractionDigits: decimals, maximumFractionDigits: decimals });
    formatters.set(decimals, found);
  }
  return found;
}

export function fixed(value: unknown, decimals: number): string {
  const number = finite(value);
  if (number == null) return "—";
  const text = formatter(decimals).format(Math.abs(number));
  return number < 0 && text !== (0).toFixed(decimals) ? `${MINUS}${text}` : text;
}

/** What is left for gas: two decimals, or three digits when it is less than one, as little ETH goes a long way. */
export function gasAmount(value: unknown): string {
  const number = finite(value);
  const small = number != null && number > 0 && number < 1;
  return fixed(value, small ? Math.min(18, 2 - Math.floor(Math.log10(number))) : 2);
}

/** Signed amount: always shows its sign, so a direction reads at a glance. */
export function signed(value: unknown, decimals = 2): string {
  const number = finite(value);
  if (number == null) return "—";
  const text = fixed(Math.abs(number), decimals);
  if (text === (0).toFixed(decimals)) return text;
  return number > 0 ? `+${text}` : `${MINUS}${text}`;
}

function trim(text: string): string {
  return text.includes(".") ? text.replace(/\.?0+$/, "") : text;
}

/** Compact quantity: 1.2M, 34.5K, 812. */
export function compact(value: unknown, decimals = 1): string {
  const number = finite(value);
  if (number == null) return "—";
  const abs = Math.abs(number);
  const sign = number < 0 ? MINUS : "";
  if (abs >= 1e9) return `${sign}${trim((abs / 1e9).toFixed(decimals))}B`;
  if (abs >= 1e6) return `${sign}${trim((abs / 1e6).toFixed(decimals))}M`;
  if (abs >= 1e4) return `${sign}${trim((abs / 1e3).toFixed(decimals))}K`;
  // Thousands keep their separator, as counts do elsewhere: 9,547, not 9547.
  if (abs >= 1000) return `${sign}${Math.round(abs).toLocaleString("en-US")}`;
  if (abs >= 1 || abs === 0) return `${sign}${trim(abs.toFixed(abs >= 100 ? 0 : 2))}`;
  // Below one, three significant figures: an order of 0.001 BTC is not "0".
  return `${sign}${trim(abs.toFixed(Math.min(10, 2 - Math.floor(Math.log10(abs)))))}`;
}

export function priceDecimals(value: unknown): number {
  const abs = Math.abs(Number(value));
  if (!Number.isFinite(abs) || abs === 0) return 2;
  if (abs >= 1000) return 2;
  if (abs >= 1) return 4;
  // Enough digits to show five significant figures of a small price.
  return Math.min(10, Math.max(4, 4 - Math.floor(Math.log10(abs))));
}

export function price(value: unknown, decimals?: number): string {
  const number = finite(value);
  if (number == null) return "—";
  return fixed(number, decimals ?? priceDecimals(number));
}

export function quantity(value: unknown): string {
  const number = finite(value);
  if (number == null) return "—";
  const abs = Math.abs(number);
  if (abs >= 1000 || Number.isInteger(number)) return fixed(number, 0);
  // Below one, three significant digits at least: a fill of 0.00003 BTC is not "0".
  return trim(fixed(number, abs >= 1 ? 2 : Math.min(10, Math.max(4, 2 - Math.floor(Math.log10(abs))))));
}

export function bps(value: unknown, decimals = 1): string {
  const number = finite(value);
  return number == null ? "—" : `${fixed(number, decimals)} bps`;
}

/**
 * A drawdown limit (the bot treats 0 as turned off): "off" for 0, whole numbers without decimals, others with
 * `decimals`, so 0.4 never reads as "0" (which would look like off).
 */
export function limit(value: unknown, decimals = 2): string {
  const number = finite(value);
  if (number == null) return "—";
  if (!(number > 0)) return "off";
  return fixed(number, Number.isInteger(number) ? 0 : decimals);
}

/** Confirm the number that will be sent, including sub-cent limits. */
export function exactLimit(value: unknown): string {
  const n = finite(value);
  return n == null ? "—" : n === 0 ? "off" : String(n);
}

export function percent(value: unknown, decimals = 0): string {
  const number = finite(value);
  return number == null ? "—" : `${fixed(number * 100, decimals)}%`;
}

/** Compact amount with its currency: "1.2M USDC". Quotes differ between strategies, so none is assumed. */
export function money(value: unknown, currency: string): string {
  const number = finite(value);
  if (number == null) return "—";
  return currency ? `${compact(number)} ${currency}` : compact(number);
}

export function duration(ms: unknown): string {
  const total = Math.max(0, Math.floor(Number(ms) / 1000));
  if (total < 60) return `${total}s`;
  const minutes = Math.floor(total / 60);
  if (minutes < 60) return `${minutes}m ${total % 60}s`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

/** "4:32", for a time that is running out; never below zero. */
export function countdown(ms: number): string {
  const seconds = Math.max(0, Math.ceil(ms / 1000));
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

export function age(ms: unknown): string {
  const number = finite(ms);
  if (number == null) return "never";
  if (number < 1000) return `${(Math.max(0, number) / 1000).toFixed(1)}s ago`;
  return `${duration(number)} ago`;
}

/** "14:03:07.412": log times, where the order of an ack and a fill matters. */
export function clockMs(unixMs: unknown): string {
  const number = finite(unixMs);
  if (number == null || number <= 0) return "—";
  return new Date(number).toISOString().slice(11, 23);
}

export function clock(unixMs: unknown, withSeconds = true): string {
  const number = finite(unixMs);
  if (number == null) return "—";
  return new Date(number).toLocaleTimeString("en-GB", {
    hour: "2-digit",
    minute: "2-digit",
    second: withSeconds ? "2-digit" : undefined,
    hour12: false,
    timeZone: "UTC",
  });
}

export function nsToMs(ns: unknown): number | null {
  const number = finite(ns);
  return number == null ? null : number / 1e6;
}

/** "Strategy:demo-quoter-1" → "demo-quoter-1". */
export function strategyName(id: unknown): string {
  return String(id ?? "").replace(/^Strategy:/, "");
}

/** A word for a count: plural(1, "alert") is "alert", plural(3, "alert") is "alerts". */
export function plural(count: number, word: string, many = `${word}s`): string {
  return count === 1 ? word : many;
}

export function modeLabel(mode: unknown): string {
  if (!mode) return "Unknown";
  if (mode === "NormalPaused") return "Normal · paused";
  if (mode === "NormalOutsideTradingHours") return "Normal · off hours";
  if (mode === "ReducePosition") return "Reduce";
  if (mode === "ReducePositionPaused") return "Reduce · paused";
  if (mode === "ReducePositionOutsideTradingHours") return "Reduce · off hours";
  return String(mode);
}

export function shortHash(text: unknown): string {
  const value = String(text ?? "");
  return value.length > 14 ? `${value.slice(0, 6)}…${value.slice(-4)}` : value;
}

export type Tone = "pos" | "neg" | "";

/** Tone of a signed value: "pos", "neg" or "" for zero and missing. */
export function tone(value: unknown): Tone {
  const number = finite(value);
  if (number == null || number === 0) return "";
  return number > 0 ? "pos" : "neg";
}
