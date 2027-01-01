import type { KeyboardEvent as ReactKeyboardEvent, ReactNode } from "react";
import { useEffect, useRef, useState } from "react";
import { cx } from "./cx.ts";
import { ScrollArea } from "./ScrollArea.tsx";
import { Icon } from "./Icon.tsx";
import { Button } from "./Button.tsx";
import { Kbd } from "./Status.tsx";
import "./Popover.css";

/** Closes on a click outside `ref` or on Escape while `open`. */
export function useDismiss(open: boolean, onClose: () => void) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!open) return;
    const onPointer = (event: PointerEvent) => {
      if (ref.current && !ref.current.contains(event.target as Node)) onClose();
    };
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.stopPropagation();
        onClose();
      }
    };
    document.addEventListener("pointerdown", onPointer);
    document.addEventListener("keydown", onKey, true);
    return () => {
      document.removeEventListener("pointerdown", onPointer);
      document.removeEventListener("keydown", onKey, true);
    };
  }, [open, onClose]);
  return ref;
}

export function Popover({ trigger, open, onClose, align = "end", children, label }: {
  trigger: ReactNode;
  open: boolean;
  onClose: () => void;
  align?: "start" | "end";
  children: ReactNode;
  label: string;
}) {
  const ref = useDismiss(open, onClose);
  // The trigger says it opens a panel and whether it is open; on closing, focus
  // that was inside the panel goes back to it instead of to the page.
  useEffect(() => {
    const trigger = ref.current?.querySelector<HTMLElement>("button, [role=button]");
    if (!trigger) return;
    // A trigger that names its own kind of popup (a menu) keeps it.
    if (!trigger.hasAttribute("aria-haspopup")) trigger.setAttribute("aria-haspopup", "dialog");
    trigger.setAttribute("aria-expanded", String(open));
    if (!open) return;
    return () => {
      const active = document.activeElement;
      const lost = active == null || active === document.body || !document.contains(active);
      const wasInside = ref.current?.querySelector(".ds-popover")?.contains(active) ?? false;
      if (lost || wasInside) trigger.focus({ preventScroll: true });
    };
  }, [open, ref]);
  return (
    <div className="ds-popover-anchor" ref={ref}>
      {trigger}
      {open ? <div className={cx("ds-popover", `ds-popover--${align}`)} role="dialog" aria-label={label}><ScrollArea className="ds-popover__scroll">{children}</ScrollArea></div> : null}
    </div>
  );
}

export interface SelectOption<T extends string> { value: T; label: ReactNode; hint?: ReactNode; shortcut?: string }

/**
 * Arrow keys, Home and End move through a menu's items; typing jumps to the
 * item whose text starts with what was typed (the typing resets after a
 * second's pause).
 */
function useMenuKeys() {
  const typed = useRef({ text: "", at: 0 });
  return (event: ReactKeyboardEvent<HTMLElement>) => {
    const items = [...event.currentTarget.querySelectorAll<HTMLElement>("[role^=menuitem]:not(:disabled)")];
    if (!items.length) return;
    const at = items.indexOf(document.activeElement as HTMLElement);
    let next: number | null = null;
    if (event.key === "ArrowDown") next = (at + 1) % items.length;
    else if (event.key === "ArrowUp") next = (at - 1 + items.length) % items.length;
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = items.length - 1;
    else if (event.key.length === 1 && !event.metaKey && !event.ctrlKey && !event.altKey) {
      const t = performance.now();
      typed.current = { text: (t - typed.current.at > 1000 ? "" : typed.current.text) + event.key.toLowerCase(), at: t };
      const query = typed.current.text;
      // Search from the item after the current one, so repeating a letter cycles.
      const order = items.map((_, i) => (at + 1 + i) % items.length);
      const found = order.find(i => (items[i].textContent ?? "").trim().toLowerCase().startsWith(query))
        ?? order.find(i => (items[i].textContent ?? "").trim().toLowerCase().startsWith(query.slice(-1)));
      if (found != null) next = found;
    }
    if (next == null) return;
    event.preventDefault();
    items[next].focus();
  };
}

/** A pill that opens a list of options: "Columns  Overview ⌄". */
export function Select<T extends string>({ label, value, options, onChange, align = "end", action, size = "md" }: {
  label: string;
  size?: "sm" | "md";
  value: T;
  options: SelectOption<T>[];
  onChange: (value: T) => void;
  action?: { label: string; onClick: () => void };
  align?: "start" | "end";
}) {
  const [open, setOpen] = useState(false);
  const menu = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const onMenuKey = useMenuKeys();
  // Opening puts focus on the chosen item; closing returns it to the pill.
  useEffect(() => {
    if (open) menu.current?.querySelector<HTMLElement>('[aria-checked="true"]')?.focus();
  }, [open]);
  const close = (refocus: boolean) => {
    setOpen(false);
    if (refocus) trigger.current?.focus();
  };
  const current = options.find(option => option.value === value);
  return (
    <Popover
      open={open}
      onClose={() => close(menu.current?.contains(document.activeElement) ?? false)}
      align={align}
      label={label}
      trigger={
        <Button
          ref={trigger}
          size={size}
          iconRight="chevronDown"
          aria-haspopup="menu"
          aria-expanded={open}
          onClick={() => setOpen(!open)}
          onKeyDown={event => {
            if (!open && (event.key === "ArrowDown" || event.key === "ArrowUp")) {
              event.preventDefault();
              setOpen(true);
            }
          }}
        >
          <span className="ds-menu__trigger-label">{label}</span>
          {current?.label}
        </Button>
      }
    >
      <div
        ref={menu}
        role="menu"
        aria-label={label}
        onKeyDown={event => {
          if (event.key === "Tab") close(false);
          else onMenuKey(event);
        }}
      >
        <div className="ds-menu__label">{label}</div>
        {options.map(option => (
          <button
            key={option.value}
            type="button"
            role="menuitemradio"
            aria-checked={option.value === value}
            tabIndex={-1}
            className="ds-menu__item"
            onClick={event => {
              onChange(option.value);
              close(event.detail === 0);
            }}
          >
            <span className="ds-menu__item-text">
              {option.label}
              {option.hint ? <span className="ds-menu__item-hint">{option.hint}</span> : null}
            </span>
            {option.shortcut ? <Kbd>{option.shortcut}</Kbd> : null}
            <span className="ds-menu__check"><Icon name="check" size={14} /></span>
          </button>
        ))}
        {action && <>
          <div className="ds-menu__divider" role="separator" />
          <button type="button" className="ds-menu__item" role="menuitem" tabIndex={-1}
            onClick={() => { close(true); action.onClick(); }}>
            {action.label}
          </button>
        </>}
      </div>
    </Popover>
  );
}

/** A small heading over a run of menu items. */
export function MenuLabel({ icon, children, className }: { icon?: ReactNode; children: ReactNode; className?: string }) {
  return <div className={cx("ds-menu__label", className)}>{icon}{children}</div>;
}

/** A plain action in a menu or a list that looks like one: its text, then a muted value on the right. */
export function MenuItem({ children, aside, disabled, onClick }: { children: ReactNode; aside?: ReactNode; disabled?: boolean; onClick: () => void }) {
  return (
    <button type="button" className="ds-menu__item" disabled={disabled} onClick={onClick}>
      <span className="ds-menu__item-text">{children}</span>
      {aside != null ? <span className="ds-menu__item-aside">{aside}</span> : null}
    </button>
  );
}
