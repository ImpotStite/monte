import { memo, useCallback, useEffect, useId, useLayoutEffect, useRef, useState } from "react";
import { Button, Icon, IconButton, MenuItem, Modal, Popover, Tabs, TextField, useConfirm } from "../../ds/index.ts";
import { isSecondaryWindow } from "../../lib/desktop.ts";
import { deleteView, NAME_LIMIT, nameError, nameView, showViewTip, type InstrumentViews as Views, type ViewAction } from "../../lib/instrumentViews.ts";
import { setPref, state, switchInstrumentView } from "../../lib/store.ts";

const TITLES = { new: "New view", duplicate: "Duplicate view", rename: "Rename view" };

export const InstrumentViews = memo(function InstrumentViews({ views }: { views: Views }) {
  const [tip, setTip] = useState(() => showViewTip(views, state.prefs.instrumentViewTipSeen, isSecondaryWindow));
  const tipId = useId();
  const create = useRef<HTMLButtonElement>(null);
  const [menu, setMenu] = useState(false);
  const [action, setAction] = useState<ViewAction | null>(null);
  const [name, setName] = useState("");
  const confirm = useConfirm();
  const bar = useRef<HTMLDivElement>(null);
  const close = useCallback(() => setAction(null), []);

  // Keep the tip for this visit only, even when the operator simply navigates away.
  useEffect(() => {
    if (!isSecondaryWindow && !state.prefs.instrumentViewTipSeen) setPref("instrumentViewTipSeen", true);
    if (views.items.length > 1) setTip(false);
  }, [views.items.length]);

  useLayoutEffect(() => {
    const tab = bar.current?.querySelector<HTMLElement>('[aria-selected="true"]');
    const strip = tab?.parentElement;
    if (!strip || !tab) return;
    if (tab.offsetLeft < strip.scrollLeft) strip.scrollLeft = tab.offsetLeft;
    else if (tab.offsetLeft + tab.offsetWidth > strip.scrollLeft + strip.clientWidth) {
      strip.scrollLeft = tab.offsetLeft + tab.offsetWidth - strip.clientWidth;
    }
  }, [views.active]);

  function edit(next: ViewAction) {
    setTip(false);
    setMenu(false);
    setName(next === "rename" ? views.active : "");
    setAction(next);
  }
  async function remove() {
    setMenu(false);
    const ok = await confirm({
      title: `Delete “${views.active}”?`,
      body: "This removes the view and its instrument order from this device. Other views stay unchanged.",
      confirmLabel: "Delete view",
      danger: true,
    });
    if (ok && state.prefs.instrumentViews === views) setPref("instrumentViews", deleteView(views));
  }

  const error = action && nameError(views, action, name);
  return (
    <div ref={bar} className="instrument-views">
      <Tabs
        label="Instrument views"
        value={views.active}
        onChange={switchInstrumentView}
        items={views.items.map(item => ({
          value: item.name, label: <span className="instrument-views__name" title={item.name}>{item.name}</span>,
          badge: <span className="subtle num">{item.panels.length}</span>,
        }))}
      />
      {isSecondaryWindow ? <span className="muted">Window only</span> : <>
        <div className={tip ? "view-tip" : undefined}>
          {tip && (
            <p id={tipId} role="note">
              <Icon name="layers" />
              Each view saves its own instrument list.
            </p>
          )}
          <Button ref={create} size="sm" variant={tip ? "secondary" : "ghost"} icon="plus"
            aria-describedby={tip ? tipId : undefined} onClick={() => edit("new")}>New view</Button>
          {tip && <IconButton size="sm" variant="ghost" icon="close" label="Dismiss view tip" onClick={() => {
            setTip(false);
            create.current?.focus({ preventScroll: true });
          }} />}
        </div>
        <Popover
          label="View options"
          open={menu}
          onClose={() => setMenu(false)}
          trigger={<IconButton size="sm" icon="more" label={`Manage view “${views.active}”`} onClick={() => setMenu(!menu)} />}
        >
          <MenuItem onClick={() => edit("rename")}>Rename view</MenuItem>
          <MenuItem onClick={() => edit("duplicate")}>Duplicate view</MenuItem>
          <MenuItem disabled={views.items.length === 1} onClick={remove}>Delete view</MenuItem>
        </Popover>
      </>}
      {action && (
        <Modal label={TITLES[action]} onClose={close}>
          <form className="instrument-views__form" onSubmit={event => {
            event.preventDefault();
            if (error) return;
            setPref("instrumentViews", nameView(views, action, name));
            close();
          }}>
            <div className="ds-modal__body">
              <h2 className="ds-modal__title">{TITLES[action]}</h2>
              <TextField label="View name" maxLength={NAME_LIMIT} value={name} onChange={event => setName(event.target.value)}
                onFocus={event => event.target.select()} error={name ? error : undefined} />
              <p className="ds-modal__text">
                {action === "duplicate" ? `Start with a copy of “${views.active}”. ` : ""}
                Each view saves its instruments and their order automatically on this device.
              </p>
            </div>
            <div className="ds-modal__footer">
              <Button variant="ghost" onClick={close}>Cancel</Button>
              <Button type="submit" variant="primary" disabled={!!error}>{action === "rename" ? "Rename" : "Create view"}</Button>
            </div>
          </form>
        </Modal>
      )}
    </div>
  );
});
