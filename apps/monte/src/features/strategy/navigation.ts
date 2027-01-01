import { state, type StrategyTab } from "../../lib/store.ts";
import { sortedStrategies } from "../strategies/model.tsx";

export const STRATEGY_TABS: { value: StrategyTab; label: string }[] = [
  { value: "performance", label: "Markouts" },
  { value: "orders", label: "Orders" },
  { value: "log", label: "Log" },
  { value: "controls", label: "Controls" },
];

/** The strategies previous / next walks through: the table as the overview shows it. */
function walkOrder() {
  // The view the operator chose, not the overview's health filter, which is not on screen here.
  return sortedStrategies(null, state.prefs.strategyView);
}

/** The strategy `step` places away in table order, for previous / next. */
export function neighbour(id: string, step: number): string | null {
  const list = walkOrder();
  if (!list.length) return null;
  const index = list.findIndex(s => s.strategy_id === id);
  return list[Math.min(list.length - 1, Math.max(0, index < 0 ? 0 : index + step))].strategy_id;
}
