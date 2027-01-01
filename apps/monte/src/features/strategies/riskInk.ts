// The colour of drawdown, shared by every view that draws it.

export const clamp01 = (v: number) => Math.min(1, Math.max(0, v));

/**
 * The colour of drawdown, continuous: calm through the first half of the
 * way to the reduce limit, warming to amber at it, and to red at shutdown.
 * Status colours are mixed, never a fourth hue, so each end means what it
 * means everywhere else.
 */
export function riskInk(share: number | null, reduce: number | null, calm: string): string {
  if (share == null) return "var(--color-text-subtle)";
  const mark = reduce != null && reduce > 0 && reduce < 1 ? reduce : 0.6;
  if (share <= mark) {
    const warm = clamp01((share / mark - 0.5) / 0.5);
    return `color-mix(in oklab, var(--color-warning) ${(warm * 100).toFixed(1)}%, ${calm})`;
  }
  const hot = clamp01((share - mark) / (1 - mark));
  return `color-mix(in oklab, var(--color-critical) ${(hot * 100).toFixed(1)}%, var(--color-warning))`;
}
