// The active view and its ordered panels are saved together. Switching views
// never copies instruments into another view or changes chart preferences.
export type Panel = { instrument: string };
export interface InstrumentViews {
  active: string;
  items: { name: string; panels: Panel[] }[];
}

export const NAME_LIMIT = 40;
const INITIAL_VIEW = "Main";

/** An upgraded workspace may already have panels, but no custom views. */
export function showViewTip(views: InstrumentViews, seen: boolean, secondary: boolean) {
  return !secondary && !seen && views.items.length === 1 && views.active === INITIAL_VIEW;
}

function cleanPanels(raw: unknown): Panel[] {
  const seen = new Set<string>();
  const panels: Panel[] = [];
  if (Array.isArray(raw)) for (const panel of raw) {
    const instrument = typeof panel?.instrument === "string" ? panel.instrument.trim() : "";
    if (!instrument || seen.has(instrument)) continue;
    seen.add(instrument);
    panels.push({ instrument });
  }
  return panels;
}

export function readViews(raw: unknown, legacy?: unknown): InstrumentViews {
  const items: InstrumentViews["items"] = [];
  const names = new Set<string>();
  if (raw && typeof raw === "object" && "items" in raw && Array.isArray(raw.items)) {
    for (const item of raw.items) {
      const name = typeof item?.name === "string" ? item.name.trim() : "";
      if (!name || name.length > NAME_LIMIT || names.has(name.toLowerCase()) || !Array.isArray(item.panels)) continue;
      names.add(name.toLowerCase());
      items.push({ name, panels: cleanPanels(item.panels) });
    }
  }
  if (!items.length) items.push({ name: INITIAL_VIEW, panels: cleanPanels(legacy) });
  const selected = raw && typeof raw === "object" && "active" in raw ? raw.active : null;
  return { active: items.find(item => item.name === selected)?.name ?? items[0].name, items };
}

export function activePanels(views: InstrumentViews) {
  return views.items.find(item => item.name === views.active)!.panels;
}

export function editPanels(views: InstrumentViews, panels: Panel[]): InstrumentViews {
  return { ...views, items: views.items.map(item => item.name === views.active ? { ...item, panels } : item) };
}

export function selectView(views: InstrumentViews, name: string): InstrumentViews {
  return name !== views.active && views.items.some(item => item.name === name) ? { ...views, active: name } : views;
}

export type ViewAction = "new" | "duplicate" | "rename";

export function nameError(views: InstrumentViews, action: ViewAction, input: string) {
  const name = input.trim();
  if (!name) return "Enter a view name.";
  if (name.length > NAME_LIMIT) return `Use at most ${NAME_LIMIT} characters.`;
  if (views.items.some(item => (action !== "rename" || item.name !== views.active) && item.name.toLowerCase() === name.toLowerCase())) {
    return "A view with this name already exists.";
  }
}

export function nameView(views: InstrumentViews, action: ViewAction, input: string): InstrumentViews {
  if (nameError(views, action, input)) return views;
  const name = input.trim();
  if (action === "rename") {
    return { active: name, items: views.items.map(item => item.name === views.active ? { ...item, name } : item) };
  }
  const panels = action === "duplicate" ? activePanels(views).slice() : [];
  return { active: name, items: [...views.items, { name, panels }] };
}

export function deleteView(views: InstrumentViews): InstrumentViews {
  if (views.items.length === 1) return views;
  const index = views.items.findIndex(item => item.name === views.active);
  const items = views.items.filter(item => item.name !== views.active);
  return { active: items[Math.min(index, items.length - 1)].name, items };
}

/** Links carry the ordered instruments only. Never replace a local view when
 * opening a different list, or change tabs on reload of a duplicate. */
export function openLinkedView(views: InstrumentViews, instruments: string[]): InstrumentViews {
  const matches = (panels: Panel[]) => panels.length === instruments.length
    && panels.every((panel, i) => panel.instrument === instruments[i]);
  if (matches(activePanels(views))) return views;
  const match = views.items.find(item => matches(item.panels));
  if (match) return selectView(views, match.name);
  const names = new Set(views.items.map(item => item.name.toLowerCase()));
  let name = "Shared";
  for (let i = 2; names.has(name.toLowerCase()); i++) name = `Shared ${i}`;
  return editPanels(nameView(views, "new", name), instruments.map(instrument => ({ instrument })));
}
