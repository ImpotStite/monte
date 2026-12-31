import { MarketsSkeleton } from "../features/markets/MarketsSkeleton.tsx";
import { SettingsSkeleton } from "../features/settings/SettingsSkeleton.tsx";
import { SimulationSkeleton, SimulationsSkeleton } from "../features/simulations/SimulationsSkeleton.tsx";
import { StrategySkeleton } from "../features/strategy/StrategySkeleton.tsx";
import type { Route } from "./router.ts";

/** The page an address leads to, while its code is on the way. */
export function PageSkeleton({ route }: { route: Route }) {
  switch (route.page) {
    case "strategy": return <StrategySkeleton id={route.id} />;
    case "markets": return <MarketsSkeleton />;
    case "simulations": return route.id ? <SimulationSkeleton id={route.id} /> : <SimulationsSkeleton />;
    case "settings": return <SettingsSkeleton tab={route.tab} />;
    default: return null;
  }
}
