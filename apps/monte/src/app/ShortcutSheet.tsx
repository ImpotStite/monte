// The keyboard shortcuts, as a searchable sheet (?), and the hint shown while
// a sequence waits for its second key ("g" then "o").
import { useMemo, useState } from "react";
import { EmptyState, Icon, Kbd, KeyCombo, Modal, Switch, keyName } from "../ds/index.ts";
import { setPref, state, useTopics } from "../lib/store.ts";
import { followers, isCharacterShortcut, usePendingStep, type Scope, type Shortcut } from "./keys.ts";
import "./shortcuts.css";

const SCOPE_TITLE: Record<Scope, string> = { global: "Everywhere", overview: "Overview", strategy: "Strategy page", markets: "Instruments page", simulations: "Simulations", settings: "Settings", watch: "Watch window", drawer: "Drawer" };

export function ShortcutSheet({ shortcuts, scope, onClose }: { shortcuts: Shortcut[]; scope: Scope; onClose: () => void }) {
  useTopics("prefs");
  const [query, setQuery] = useState("");
  // This page's keys first, then those that work everywhere, then other pages'.
  const order: Scope[] = [scope, "global", ...(["overview", "strategy", "markets"] as Scope[]).filter(s => s !== scope)];
  const sections = useMemo(() => {
    const words = query.toLowerCase().split(/\s+/).filter(Boolean);
    const matches = (s: Shortcut) => {
      const text = `${s.label} ${s.group} ${s.keys} ${s.keys.split(/[ +]/).map(keyName).join(" ")}`.toLowerCase();
      return words.every(word => text.includes(word));
    };
    return order
      .filter((s, i) => order.indexOf(s) === i)
      .map(s => ({ scope: s, items: shortcuts.filter(item => item.scope === s && !item.hidden && matches(item)) }))
      .filter(section => section.items.length);
  }, [shortcuts, query, scope]);
  const off = !state.prefs.characterKeys;

  return (
    <Modal onClose={onClose} label="Keyboard shortcuts" className="shortcut-sheet" wide>
      <div className="ds-command__input">
        <Icon name="search" size={18} />
        <input value={query} onChange={event => setQuery(event.target.value)} placeholder="Search shortcuts…" aria-label="Search shortcuts" data-autofocus />
      </div>
      <div className="shortcut-sheet__body">
        {sections.length === 0 ? <EmptyState size="sm" icon="search" title={<>No shortcut matches “{query}”</>} /> : null}
        {sections.map(section => (
          <section key={section.scope} className="shortcut-sheet__section" aria-label={SCOPE_TITLE[section.scope]}>
            <h3 className="shortcut-sheet__title">
              {SCOPE_TITLE[section.scope]}
              {section.scope === scope && scope !== "global" ? <span className="shortcut-sheet__here">This page</span> : null}
            </h3>
            <dl className="shortcut-sheet__list">
              {section.items.map(item => (
                <div key={item.id} className="shortcut-sheet__row" data-off={off && isCharacterShortcut(item.keys) ? "" : undefined}>
                  <dt>{item.label}</dt>
                  <dd>
                    <KeyCombo keys={item.keys} />
                    {item.also?.length && !item.keys.startsWith("g ") && item.id !== "ov-views" && item.id !== "st-tabs" ? (
                      <span className="shortcut-sheet__also">or <KeyCombo keys={item.also[0]} /></span>
                    ) : null}
                  </dd>
                </div>
              ))}
            </dl>
          </section>
        ))}
      </div>
      <footer className="shortcut-sheet__foot">
        <Switch checked={state.prefs.characterKeys} onChange={on => setPref("characterKeys", on)}>
          Single-key shortcuts
        </Switch>
        <span className="shortcut-sheet__note">
          {off ? "Off: only shortcuts with ⌘, Ctrl or Alt work, and arrows, Enter and Esc." : "Letters and symbols on their own. Turn off if you type by voice."}
        </span>
      </footer>
    </Modal>
  );
}

/** While "g" waits for its second key: what can follow, so the keys teach themselves. */
export function SequenceHint({ shortcuts, scope }: { shortcuts: Shortcut[]; scope: Scope }) {
  const step = usePendingStep();
  if (!step) return null;
  const next = followers(step, shortcuts, { scope, characterKeys: true, overlay: false });
  if (!next.length) return null;
  return (
    <div className="sequence-hint" role="status">
      <Kbd>{keyName(step)}</Kbd>
      <span className="sequence-hint__then">then</span>
      {next.map(item => (
        <span key={item.key} className="sequence-hint__item">
          <Kbd>{item.key === "1" ? "1–9" : keyName(item.key)}</Kbd>
          {item.key === "1" ? "Strategy" : item.label}
        </span>
      ))}
    </div>
  );
}
