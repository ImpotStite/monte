import { workspace, setWorkspace } from "../../lib/store.ts";

export function addPanels(instruments: string[]): number {
  const existing = new Set(workspace().map(panel => panel.instrument));
  const added = [...new Set(instruments)].filter(i => !existing.has(i));
  if (added.length) setWorkspace(workspace().concat(added.map(instrument => ({ instrument }))));
  return added.length;
}
