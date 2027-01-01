// Keeping a live list still while someone is aiming at it.

/**
 * `rows` in the order they were last shown in: those already there keep their
 * place, those gone leave it, and new ones go last, where they move nothing.
 */
export function keepOrder<Row>(rows: readonly Row[], rowKey: (row: Row) => string, shown: readonly string[]): readonly Row[] {
  const place = new Map(shown.map((key, i) => [key, i]));
  const at = (row: Row) => place.get(rowKey(row)) ?? shown.length;
  // The sort is stable, so new rows stay in their own order after the rest.
  return [...rows].sort((a, b) => at(a) - at(b));
}
