import { useCallback, useRef, useState } from "react";
import { Button, Grip, Icon, IconButton, Modal, ScrollArea, Select, useReorder, type SelectOption } from "../../ds/index.ts";
import { isDesktop } from "../../lib/desktop.ts";
import { moved } from "../../lib/layout.ts";
import { setPref, state, type TableView } from "../../lib/store.ts";
import { canAdd, METRICS, PRESETS, PRESET_KEYS, visibleColumns, type MetricKey } from "../../lib/strategyColumns.ts";
import { COLUMNS } from "../strategies/model.tsx";
import "./columns.css";

const presets: SelectOption<TableView>[] = PRESET_KEYS.map((key, index) => ({
  value: key, label: PRESETS[key].label, hint: PRESETS[key].hint, shortcut: String(index + 1),
}));

export function ColumnPicker() {
  const [editing, setEditing] = useState(false);
  const close = useCallback(() => setEditing(false), []);
  const { tableView, customColumns } = state.prefs;
  return (
    <>
      <Select<TableView> size="sm" label="Columns" value={tableView}
        options={customColumns ? [...presets, { value: "custom", label: "Custom" }] : presets}
        onChange={view => setPref("tableView", view)}
        action={{ label: customColumns ? "Edit custom columns…" : "Customize columns…", onClick: () => setEditing(true) }}
      />
      {editing && <ColumnEditor onClose={close} />}
    </>
  );
}

function ColumnEditor({ onClose }: { onClose: () => void }) {
  const { customColumns } = state.prefs;
  const columns = customColumns ?? visibleColumns(state.prefs);
  const available = METRICS.filter(key => canAdd(columns, key));
  const editor = useRef<HTMLDivElement>(null);
  const [notice, setNotice] = useState("");
  const reorder = useReorder<HTMLDivElement>({
    count: columns.length,
    label: i => COLUMNS[columns[i]].label,
    onMove: (from, to) => {
      // A pointer drop settles after a short animation. A later edit takes priority.
      if ((state.prefs.customColumns ?? visibleColumns(state.prefs)) === columns) {
        setPref("customColumns", moved(columns, from, to, false));
      }
    },
  });

  function toggle(key: MetricKey, add: boolean, keyboard: boolean) {
    const next = add ? [...columns, key] : columns.filter(k => k !== key);
    setPref("customColumns", next);
    setNotice(`${COLUMNS[key].label} ${add ? "added" : "removed"}. ${next.length} optional columns shown.`);
    // The activated button just left its list. Keep keyboard focus on the same metric.
    requestAnimationFrame(() => {
      const row = editor.current?.querySelector<HTMLElement>(`[data-metric="${key}"]`);
      if (keyboard) row?.querySelector("button")?.focus();
      else if (add) row?.scrollIntoView({ block: "nearest" });
    });
  }

  return (
    <Modal wide label="Customize columns" onClose={onClose} className="column-editor" draggableTitlebar={isDesktop}>
      <header className="column-editor__header" data-tauri-drag-region={isDesktop ? "" : undefined}>
        <h2 className="ds-modal__title">Customize columns</h2>
        <IconButton icon="close" variant="ghost" label="Close column editor" onClick={onClose} />
      </header>
      <p className="column-editor__hint">Strategy, Status and Mode always stay first. Changes save automatically.</p>
      <div className="column-editor__lists" ref={editor}>
        <section>
          <h3>Shown <span>{columns.length}</span></h3>
          <div className="column-editor__box"><ScrollArea className="column-editor__list" outerRef={reorder.container}>
            {columns.map((key, index) => (
              <div key={key} className="ds-slot" data-reorder-item data-metric={key}>
                <div className="column-editor__row">
                  <Grip className="ds-movable" {...reorder.handle(index)} {...reorder.grip(index)} />
                  <span>{COLUMNS[key].label}</span>
                  <IconButton size="sm" icon="minus" variant="ghost" label={`Hide ${COLUMNS[key].label}`}
                    onClick={event => toggle(key, false, event.detail === 0)} />
                </div>
              </div>
            ))}
            {!columns.length && <p>Only the three fixed columns are shown.</p>}
          </ScrollArea></div>
        </section>
        <section>
          <h3>Available <span>{available.length}</span></h3>
          <div className="column-editor__box"><ScrollArea className="column-editor__list">
            {available.map(key => (
              <div key={key} data-metric={key}>
                <button type="button" className="column-editor__row" aria-label={`Show ${COLUMNS[key].label}`}
                  onClick={event => toggle(key, true, event.detail === 0)}>
                  <span>{COLUMNS[key].label}</span><Icon name="plus" size={16} />
                </button>
              </div>
            ))}
            {!available.length && <p>All metrics are shown.</p>}
          </ScrollArea></div>
        </section>
      </div>
      <p className="column-editor__hint">Drag to reorder, or press Space on a grip and use the arrow keys. Hide a pair to add its metrics separately.</p>
      <div className="sr-only" role="status">{notice}</div>
      <div className="sr-only" role="status">{reorder.message}</div>
      <footer className="ds-modal__footer">
        <Button size="sm" variant="ghost" icon="undo" disabled={!customColumns} onClick={() => {
          setPref("customColumns", null);
          setNotice("Overview restored.");
        }}>Restore defaults</Button>
        <Button variant="primary" onClick={onClose}>Done</Button>
      </footer>
    </Modal>
  );
}
