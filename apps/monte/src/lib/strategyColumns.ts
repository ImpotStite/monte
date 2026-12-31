// The strategy, its mode and its alert indicator stay in place in every layout.
export const PRESETS = {
  overview: {
    label: "Overview", hint: "PnL and its last hour, drawdown, volume, fees",
    columns: ["pnl", "trend", "drawdown", "position", "volume", "fees", "mo16"],
  },
  risk: {
    label: "Risk", hint: "Limits, high water, fair value",
    columns: ["pnl", "position", "drawdown", "hwm", "reduce", "shutdown", "fairValue", "midOffset"],
  },
  execution: {
    label: "Execution", hint: "Orders, fills, rejects, gas",
    columns: ["pnl", "orders", "submits", "cancels", "fills", "fillRatio", "rejects", "cancelRejects", "errors", "gas"],
  },
  markouts: {
    label: "Markouts", hint: "Net markout by horizon",
    columns: ["pnl", "mo0", "mo1", "mo2", "mo4", "mo8", "mo16", "fees"],
  },
} as const;

export const PRESET_KEYS = Object.keys(PRESETS) as (keyof typeof PRESETS)[];
export const TABLE_VIEWS = [...PRESET_KEYS, "custom"] as const;
export type TableView = (typeof TABLE_VIEWS)[number];
export type MetricKey = (typeof PRESETS)[keyof typeof PRESETS]["columns"][number] | "activity" | "rejections";
/** Every column a custom layout can take: those of the presets, and two pairs in one column: submits with cancels, rejects with cancel rejects. */
export const METRICS = [...new Set<MetricKey>([...PRESET_KEYS.flatMap(key => PRESETS[key].columns), "activity", "rejections"])];

// Include padding and the sort arrow. Each layout keeps its column widths
// as live counts, signs and decimal places change.
const widths: Partial<Record<MetricKey, number>> = {
  pnl: 92, position: 96, activity: 90, fills: 72, fees: 76, volume: 88, trend: 116, mo16: 88,
  drawdown: 170, midOffset: 114, fairValue: 116, hwm: 108, errors: 116, gas: 128,
};

export function metricWidth(key: MetricKey): number {
  return widths[key] ?? 100;
}

interface Layout {
  tableView: TableView;
  customColumns: MetricKey[] | null;
}

export function visibleColumns({ tableView, customColumns }: Layout): readonly MetricKey[] {
  return tableView === "custom" ? customColumns ?? PRESETS.overview.columns : PRESETS[tableView].columns;
}

// A metric can be displayed on its own or in a pair, never twice.
const pairs: Partial<Record<MetricKey, MetricKey[]>> = {
  activity: ["submits", "cancels"],
  rejections: ["rejects", "cancelRejects"],
};

export function canAdd(columns: readonly MetricKey[], key: MetricKey): boolean {
  return !columns.some(other => other === key || pairs[key]?.includes(other) || pairs[other]?.includes(key));
}

export function readColumns(value: unknown): MetricKey[] | null {
  if (!Array.isArray(value)) return null;
  const columns: MetricKey[] = [];
  for (const key of value) {
    if (METRICS.includes(key) && canAdd(columns, key)) columns.push(key);
  }
  // An empty selection intentionally keeps just the fixed columns.
  return value.length && !columns.length ? null : columns;
}

export function validSort(layout: Layout, sort: { key: string; dir: 1 | -1 }) {
  const keys: readonly string[] = ["severity", "name", "mode", ...visibleColumns(layout)];
  return keys.includes(sort?.key) && (sort.dir === 1 || sort.dir === -1) ? sort : { key: "severity", dir: 1 as const };
}
